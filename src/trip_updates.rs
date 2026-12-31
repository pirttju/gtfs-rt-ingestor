use crate::auth::{HeaderAuthConfig, SecretResolver};
use crate::gtfs_rt::{trip_update::StopTimeUpdate, FeedMessage};
use crate::static_cache::{StaticTripCache, StaticTripSnapshot};
use crate::trip_key::{CompositeLookup, TripKeyMode};
use anyhow::{Context, Result};
use chrono::{DateTime, Duration, NaiveDate, TimeZone, Timelike, Utc};
use chrono_tz::Tz;
use deadpool_postgres::Pool;
use prost::Message;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, info, warn};

const UPSERT_CHUNK_SIZE: usize = 5_000;

#[derive(Debug, Clone)]
pub struct RtFeedConfig {
    pub feed_id: i16,
    pub slug: String,
    pub timezone: Tz,
    pub trip_updates_url: String,
    pub auth_headers: HeaderAuthConfig,
    pub trip_key_mode: TripKeyMode,
}

#[derive(Debug)]
struct TripExecRow {
    service_date: NaiveDate,
    feed_id: i16,
    trip_id: String,
    start_time_sec: Option<i32>,
    route_id: Option<String>,
    route_short_name: Option<String>,
    route_type: Option<i16>,
    direction_id: Option<i16>,
    trip_headsign: Option<String>,
    block_id: Option<String>,
    scheduled_start_at: Option<DateTime<Utc>>,
    scheduled_end_at: Option<DateTime<Utc>>,
    schedule_relationship: i16,
    vehicle_id: Option<String>,
    vehicle_label: Option<String>,
    vehicle_license_plate: Option<String>,
    last_delay_sec: Option<i32>,
    last_rt_update_at: DateTime<Utc>,
}

#[derive(Debug)]
struct StopExecRow {
    service_date: NaiveDate,
    feed_id: i16,
    trip_id: String,
    stop_sequence: i32,
    stop_id: String,
    scheduled_arrival_at: Option<DateTime<Utc>>,
    scheduled_departure_at: Option<DateTime<Utc>>,
    actual_arrival_at: Option<DateTime<Utc>>,
    arrival_delay_sec: Option<i32>,
    actual_departure_at: Option<DateTime<Utc>>,
    departure_delay_sec: Option<i32>,
    schedule_relationship: i16,
    updated_at: DateTime<Utc>,
}

pub struct TripUpdatesWorker {
    feed: RtFeedConfig,
    http: reqwest::Client,
    pool: Pool,
    secrets: SecretResolver,
    static_cache: StaticTripCache,
    last_header_ts: Option<u64>,
}

impl TripUpdatesWorker {
    pub fn new(
        feed: RtFeedConfig,
        http: reqwest::Client,
        pool: Pool,
        secrets: SecretResolver,
        static_cache: StaticTripCache,
    ) -> Self {
        Self {
            feed,
            http,
            pool,
            secrets,
            static_cache,
            last_header_ts: None,
        }
    }

    /// Executes a single poll -> decode -> enrich -> bulk upsert cycle.
    pub async fn poll_once(&mut self) -> Result<()> {
        let headers = self
            .secrets
            .resolve_headers(&self.feed.auth_headers)
            .await
            .with_context(|| format!("resolving auth headers for '{}'", self.feed.slug))?;

        let resp = self
            .http
            .get(&self.feed.trip_updates_url)
            .headers(headers)
            .send()
            .await
            .context("fetching TripUpdates feed")?
            .error_for_status()?;

        let bytes = resp.bytes().await.context("reading TripUpdates body")?;
        let feed_msg = FeedMessage::decode(bytes).context("decoding GTFS-RT protobuf")?;

        // Skip reprocessing if upstream feed header timestamp hasn't advanced
        if let Some(ts) = feed_msg.header.timestamp {
            if self.last_header_ts == Some(ts) {
                debug!(feed = %self.feed.slug, ts, "Feed header timestamp unchanged, skipping");
                return Ok(());
            }
            self.last_header_ts = Some(ts);
        }

        if !feed_msg.entity.iter().any(|e| e.trip_update.is_some()) {
            debug!(feed = %self.feed.slug, "No trip updates in feed");
            return Ok(());
        }

        let feed_time = feed_msg
            .header
            .timestamp
            .and_then(|ts| DateTime::from_timestamp(ts as i64, 0))
            .unwrap_or_else(Utc::now);

        // Batch-resolve static metadata according to this feed's trip_key_mode
        let mut static_by_tid: HashMap<String, Arc<StaticTripSnapshot>> = HashMap::new();
        let mut static_by_comp: HashMap<CompositeLookup, Arc<StaticTripSnapshot>> = HashMap::new();

        match self.feed.trip_key_mode {
            TripKeyMode::TripId => {
                let trip_ids: Vec<String> = feed_msg
                    .entity
                    .iter()
                    .filter_map(|e| e.trip_update.as_ref()?.trip.trip_id.clone())
                    .filter(|s| !s.is_empty())
                    .collect();
                if !trip_ids.is_empty() {
                    static_by_tid = self
                        .static_cache
                        .get_batch(&self.pool, self.feed.feed_id, &trip_ids)
                        .await?;
                }
            }
            TripKeyMode::Composite => {
                let comp_keys: Vec<CompositeLookup> = feed_msg
                    .entity
                    .iter()
                    .filter_map(|e| {
                        let tu = e.trip_update.as_ref()?;
                        CompositeLookup::from_descriptor(&tu.trip, feed_time, self.feed.timezone)
                    })
                    .collect();
                if !comp_keys.is_empty() {
                    static_by_comp = self
                        .static_cache
                        .get_batch_composite(&self.pool, self.feed.feed_id, &comp_keys)
                        .await?;
                }
            }
        }

        // Deduplicate by primary key so malformed duplicate feed entities never fail ON CONFLICT
        let mut trip_rows: HashMap<(NaiveDate, String), TripExecRow> =
            HashMap::with_capacity(feed_msg.entity.len());
        let mut stop_rows: HashMap<(NaiveDate, String, i32), StopExecRow> =
            HashMap::with_capacity(feed_msg.entity.len() * 10);

        let today_utc = Utc::now().date_naive();
        let min_valid_date = today_utc - Duration::days(2);
        let max_valid_date = today_utc + Duration::days(2);

        for entity in &feed_msg.entity {
            let Some(tu) = &entity.trip_update else { continue };

            let (trip_id, service_date, static_snap) = match self.feed.trip_key_mode {
                TripKeyMode::TripId => {
                    let Some(tid) = tu.trip.trip_id.as_deref().filter(|s| !s.is_empty()) else {
                        continue;
                    };
                    let snap = static_by_tid.get(tid);
                    let sdate = infer_service_date(
                        tu.trip.start_date.as_deref(),
                        snap.and_then(|s| s.first_departure_sec()),
                        feed_time,
                        self.feed.timezone,
                    );
                    (tid.to_string(), sdate, snap)
                }
                TripKeyMode::Composite => {
                    let Some(key) =
                        CompositeLookup::from_descriptor(&tu.trip, feed_time, self.feed.timezone)
                    else {
                        continue;
                    };
                    let snap = static_by_comp.get(&key);
                    (key.canonical_id(), key.service_date, snap)
                }
            };

            // Guard against bogus upstream dates (e.g., 1970-01-01) that have no partition
            if service_date < min_valid_date || service_date > max_valid_date {
                warn!(
                    feed = %self.feed.slug,
                    trip_id = %trip_id,
                    %service_date,
                    "Ignoring TripUpdate with out-of-window service_date"
                );
                continue;
            }

            let update_ts = tu
                .timestamp
                .and_then(|ts| DateTime::from_timestamp(ts as i64, 0))
                .unwrap_or(feed_time);

            let sched_rel = tu.trip.schedule_relationship.unwrap_or(0) as i16;
            let start_time_sec = tu
                .trip
                .start_time
                .as_deref()
                .and_then(parse_hhmmss_opt)
                .or_else(|| static_snap.and_then(|s| s.first_departure_sec()));

            let scheduled_start_at = static_snap
                .and_then(|s| s.first_departure_sec())
                .and_then(|sec| gtfs_sec_to_utc(service_date, sec, self.feed.timezone));

            let scheduled_end_at = static_snap
                .and_then(|s| s.last_arrival_sec())
                .and_then(|sec| gtfs_sec_to_utc(service_date, sec, self.feed.timezone));

            // Process StopTimeUpdates (with static alignment & delay propagation)
            let derived_delay = self.process_stop_updates(
                service_date,
                &trip_id,
                &tu.stop_time_update,
                static_snap.map(Arc::as_ref),
                update_ts,
                &mut stop_rows,
            );

            let last_delay_sec = tu.delay.or(derived_delay);

            let vehicle = tu.vehicle.as_ref();
            let row = TripExecRow {
                service_date,
                feed_id: self.feed.feed_id,
                trip_id: trip_id.clone(),
                start_time_sec,
                route_id: tu
                    .trip
                    .route_id
                    .clone()
                    .filter(|s| !s.is_empty())
                    .or_else(|| static_snap.map(|s| s.route_id.clone())),
                route_short_name: static_snap.and_then(|s| s.route_short_name.clone()),
                route_type: static_snap.map(|s| s.route_type),
                direction_id: tu
                    .trip
                    .direction_id
                    .map(|d| d as i16)
                    .or_else(|| static_snap.and_then(|s| s.direction_id)),
                trip_headsign: static_snap.and_then(|s| s.trip_headsign.clone()),
                block_id: static_snap.and_then(|s| s.block_id.clone()),
                scheduled_start_at,
                scheduled_end_at,
                schedule_relationship: sched_rel,
                vehicle_id: vehicle.and_then(|v| v.id.clone()).filter(|s| !s.is_empty()),
                vehicle_label: vehicle.and_then(|v| v.label.clone()).filter(|s| !s.is_empty()),
                vehicle_license_plate: vehicle
                    .and_then(|v| v.license_plate.clone())
                    .filter(|s| !s.is_empty()),
                last_delay_sec,
                last_rt_update_at: update_ts,
            };

            trip_rows.insert((service_date, trip_id), row);
        }

        let trip_batch: Vec<TripExecRow> = trip_rows.into_values().collect();
        let stop_batch: Vec<StopExecRow> = stop_rows.into_values().collect();

        let trip_count = trip_batch.len();
        let stop_count = stop_batch.len();

        self.upsert_trip_executions(&trip_batch).await?;
        self.upsert_stop_time_executions(&stop_batch).await?;

        info!(
            feed = %self.feed.slug,
            trips = trip_count,
            stop_updates = stop_count,
            "Synced TripUpdates"
        );
        Ok(())
    }

    /// Maps GTFS-RT StopTimeUpdates onto static stop_times, deriving missing delay/time pairs
    /// and propagating delays downstream per GTFS-RT specification.
    /// Returns a representative current delay (seconds) for the trip.
    fn process_stop_updates(
        &self,
        service_date: NaiveDate,
        trip_id: &str,
        updates: &[StopTimeUpdate],
        static_snap: Option<&StaticTripSnapshot>,
        updated_at: DateTime<Utc>,
        out: &mut HashMap<(NaiveDate, String, i32), StopExecRow>,
    ) -> Option<i32> {
        let mut first_observed_delay: Option<i32> = None;

        if let Some(snap) = static_snap {
            // Index explicit GTFS-RT updates onto static stop indices
            let mut by_idx: HashMap<usize, &StopTimeUpdate> = HashMap::with_capacity(updates.len());
            let mut cursor = 0usize;

            for stu in updates {
                let matched_idx = if let Some(seq) = stu.stop_sequence {
                    let seq_i32 = seq as i32;
                    snap.stops.iter().position(|s| s.stop_sequence == seq_i32)
                } else if let Some(sid) = stu.stop_id.as_deref() {
                    // Match forward from cursor so looped routes match the right occurrence
                    snap.stops[cursor..]
                        .iter()
                        .position(|s| s.stop_id == sid)
                        .map(|rel| cursor + rel)
                        .or_else(|| snap.stops.iter().position(|s| s.stop_id == sid))
                } else {
                    None
                };

                if let Some(idx) = matched_idx {
                    cursor = idx + 1;
                    by_idx.insert(idx, stu);
                }
            }

            // Walk static stops in order to apply explicit updates + propagate downstream delay
            let mut propagated_delay: Option<i32> = None;

            for (idx, st) in snap.stops.iter().enumerate() {
                let sched_arr = st
                    .arrival_sec
                    .and_then(|s| gtfs_sec_to_utc(service_date, s, self.feed.timezone));
                let sched_dep = st
                    .departure_sec
                    .and_then(|s| gtfs_sec_to_utc(service_date, s, self.feed.timezone));

                if let Some(stu) = by_idx.get(&idx) {
                    let rel = stu.schedule_relationship.unwrap_or(0) as i16;
                    if rel == 2 {
                        // NO_DATA resets propagation
                        propagated_delay = None;
                    }

                    let (act_arr, arr_delay) =
                        resolve_event(stu.arrival.as_ref(), sched_arr, propagated_delay);
                    let dep_fallback = arr_delay.or(propagated_delay);
                    let (act_dep, dep_delay) =
                        resolve_event(stu.departure.as_ref(), sched_dep, dep_fallback);

                    if rel == 0 {
                        propagated_delay = dep_delay.or(arr_delay).or(propagated_delay);
                        if first_observed_delay.is_none() {
                            first_observed_delay = dep_delay.or(arr_delay);
                        }
                    }

                    out.insert(
                        (service_date, trip_id.to_string(), st.stop_sequence),
                        StopExecRow {
                            service_date,
                            feed_id: self.feed.feed_id,
                            trip_id: trip_id.to_string(),
                            stop_sequence: st.stop_sequence,
                            stop_id: stu.stop_id.clone().unwrap_or_else(|| st.stop_id.clone()),
                            scheduled_arrival_at: sched_arr,
                            scheduled_departure_at: sched_dep,
                            actual_arrival_at: act_arr,
                            arrival_delay_sec: arr_delay,
                            actual_departure_at: act_dep,
                            departure_delay_sec: dep_delay,
                            schedule_relationship: rel,
                            updated_at,
                        },
                    );
                } else if let Some(delay) = propagated_delay {
                    // Propagate delay to subsequent stops omitted from StopTimeUpdate
                    out.insert(
                        (service_date, trip_id.to_string(), st.stop_sequence),
                        StopExecRow {
                            service_date,
                            feed_id: self.feed.feed_id,
                            trip_id: trip_id.to_string(),
                            stop_sequence: st.stop_sequence,
                            stop_id: st.stop_id.clone(),
                            scheduled_arrival_at: sched_arr,
                            scheduled_departure_at: sched_dep,
                            actual_arrival_at: sched_arr
                                .map(|t| t + Duration::seconds(delay as i64)),
                            arrival_delay_sec: Some(delay),
                            actual_departure_at: sched_dep
                                .map(|t| t + Duration::seconds(delay as i64)),
                            departure_delay_sec: Some(delay),
                            schedule_relationship: 0,
                            updated_at,
                        },
                    );
                }
            }
        } else {
            // No static schedule (e.g., ADDED / UNSCHEDULED trip): store raw realtime stops
            for (fallback_seq, stu) in updates.iter().enumerate() {
                let Some(stop_id) = stu.stop_id.clone() else { continue };
                let seq = stu
                    .stop_sequence
                    .map(|s| s as i32)
                    .unwrap_or((fallback_seq + 1) as i32);
                let rel = stu.schedule_relationship.unwrap_or(0) as i16;
                let (act_arr, arr_delay) = resolve_event(stu.arrival.as_ref(), None, None);
                let (act_dep, dep_delay) = resolve_event(stu.departure.as_ref(), None, None);

                if first_observed_delay.is_none() {
                    first_observed_delay = dep_delay.or(arr_delay);
                }

                out.insert(
                    (service_date, trip_id.to_string(), seq),
                    StopExecRow {
                        service_date,
                        feed_id: self.feed.feed_id,
                        trip_id: trip_id.to_string(),
                        stop_sequence: seq,
                        stop_id,
                        scheduled_arrival_at: None,
                        scheduled_departure_at: None,
                        actual_arrival_at: act_arr,
                        arrival_delay_sec: arr_delay,
                        actual_departure_at: act_dep,
                        departure_delay_sec: dep_delay,
                        schedule_relationship: rel,
                        updated_at,
                    },
                );
            }
        }

        first_observed_delay
    }

    async fn upsert_trip_executions(&self, rows: &[TripExecRow]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let client = self.pool.get().await?;

        for chunk in rows.chunks(UPSERT_CHUNK_SIZE) {
            let n = chunk.len();
            let mut service_dates = Vec::with_capacity(n);
            let mut feed_ids = Vec::with_capacity(n);
            let mut trip_ids = Vec::with_capacity(n);
            let mut start_time_secs = Vec::with_capacity(n);
            let mut route_ids = Vec::with_capacity(n);
            let mut route_short_names = Vec::with_capacity(n);
            let mut route_types = Vec::with_capacity(n);
            let mut direction_ids = Vec::with_capacity(n);
            let mut trip_headsigns = Vec::with_capacity(n);
            let mut block_ids = Vec::with_capacity(n);
            let mut scheduled_starts = Vec::with_capacity(n);
            let mut scheduled_ends = Vec::with_capacity(n);
            let mut sched_rels = Vec::with_capacity(n);
            let mut vehicle_ids = Vec::with_capacity(n);
            let mut vehicle_labels = Vec::with_capacity(n);
            let mut vehicle_plates = Vec::with_capacity(n);
            let mut last_delays = Vec::with_capacity(n);
            let mut last_updates = Vec::with_capacity(n);

            for r in chunk {
                service_dates.push(r.service_date);
                feed_ids.push(r.feed_id);
                trip_ids.push(r.trip_id.as_str());
                start_time_secs.push(r.start_time_sec);
                route_ids.push(r.route_id.as_deref());
                route_short_names.push(r.route_short_name.as_deref());
                route_types.push(r.route_type);
                direction_ids.push(r.direction_id);
                trip_headsigns.push(r.trip_headsign.as_deref());
                block_ids.push(r.block_id.as_deref());
                scheduled_starts.push(r.scheduled_start_at);
                scheduled_ends.push(r.scheduled_end_at);
                sched_rels.push(r.schedule_relationship);
                vehicle_ids.push(r.vehicle_id.as_deref());
                vehicle_labels.push(r.vehicle_label.as_deref());
                vehicle_plates.push(r.vehicle_license_plate.as_deref());
                last_delays.push(r.last_delay_sec);
                last_updates.push(r.last_rt_update_at);
            }

            client
                .execute(
                    "INSERT INTO gtfs_history.trip_executions (
                        service_date, feed_id, trip_id, start_time_sec,
                        route_id, route_short_name, route_type, direction_id,
                        trip_headsign, block_id, scheduled_start_at, scheduled_end_at,
                        schedule_relationship, vehicle_id, vehicle_label,
                        vehicle_license_plate, last_delay_sec, last_rt_update_at
                     )
                     SELECT * FROM UNNEST(
                        $1::date[], $2::int2[], $3::text[], $4::int4[],
                        $5::text[], $6::text[], $7::int2[], $8::int2[],
                        $9::text[], $10::text[], $11::timestamptz[], $12::timestamptz[],
                        $13::int2[], $14::text[], $15::text[],
                        $16::text[], $17::int4[], $18::timestamptz[]
                     )
                     ON CONFLICT (service_date, feed_id, trip_id) DO UPDATE SET
                        start_time_sec        = COALESCE(gtfs_history.trip_executions.start_time_sec, EXCLUDED.start_time_sec),
                        route_id              = COALESCE(gtfs_history.trip_executions.route_id, EXCLUDED.route_id),
                        route_short_name      = COALESCE(gtfs_history.trip_executions.route_short_name, EXCLUDED.route_short_name),
                        route_type            = COALESCE(gtfs_history.trip_executions.route_type, EXCLUDED.route_type),
                        direction_id          = COALESCE(gtfs_history.trip_executions.direction_id, EXCLUDED.direction_id),
                        trip_headsign         = COALESCE(gtfs_history.trip_executions.trip_headsign, EXCLUDED.trip_headsign),
                        block_id              = COALESCE(gtfs_history.trip_executions.block_id, EXCLUDED.block_id),
                        scheduled_start_at    = COALESCE(gtfs_history.trip_executions.scheduled_start_at, EXCLUDED.scheduled_start_at),
                        scheduled_end_at      = COALESCE(gtfs_history.trip_executions.scheduled_end_at, EXCLUDED.scheduled_end_at),
                        schedule_relationship = EXCLUDED.schedule_relationship,
                        vehicle_id            = COALESCE(EXCLUDED.vehicle_id, gtfs_history.trip_executions.vehicle_id),
                        vehicle_label         = COALESCE(EXCLUDED.vehicle_label, gtfs_history.trip_executions.vehicle_label),
                        vehicle_license_plate = COALESCE(EXCLUDED.vehicle_license_plate, gtfs_history.trip_executions.vehicle_license_plate),
                        last_delay_sec        = COALESCE(EXCLUDED.last_delay_sec, gtfs_history.trip_executions.last_delay_sec),
                        last_rt_update_at     = GREATEST(gtfs_history.trip_executions.last_rt_update_at, EXCLUDED.last_rt_update_at)",
                    &[
                        &service_dates,
                        &feed_ids,
                        &trip_ids,
                        &start_time_secs,
                        &route_ids,
                        &route_short_names,
                        &route_types,
                        &direction_ids,
                        &trip_headsigns,
                        &block_ids,
                        &scheduled_starts,
                        &scheduled_ends,
                        &sched_rels,
                        &vehicle_ids,
                        &vehicle_labels,
                        &vehicle_plates,
                        &last_delays,
                        &last_updates,
                    ],
                )
                .await
                .context("upserting trip_executions batch")?;
        }
        Ok(())
    }

    async fn upsert_stop_time_executions(&self, rows: &[StopExecRow]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let client = self.pool.get().await?;

        for chunk in rows.chunks(UPSERT_CHUNK_SIZE) {
            let n = chunk.len();
            let mut service_dates = Vec::with_capacity(n);
            let mut feed_ids = Vec::with_capacity(n);
            let mut trip_ids = Vec::with_capacity(n);
            let mut stop_seqs = Vec::with_capacity(n);
            let mut stop_ids = Vec::with_capacity(n);
            let mut sched_arrs = Vec::with_capacity(n);
            let mut sched_deps = Vec::with_capacity(n);
            let mut act_arrs = Vec::with_capacity(n);
            let mut arr_delays = Vec::with_capacity(n);
            let mut act_deps = Vec::with_capacity(n);
            let mut dep_delays = Vec::with_capacity(n);
            let mut sched_rels = Vec::with_capacity(n);
            let mut updated_ats = Vec::with_capacity(n);

            for r in chunk {
                service_dates.push(r.service_date);
                feed_ids.push(r.feed_id);
                trip_ids.push(r.trip_id.as_str());
                stop_seqs.push(r.stop_sequence);
                stop_ids.push(r.stop_id.as_str());
                sched_arrs.push(r.scheduled_arrival_at);
                sched_deps.push(r.scheduled_departure_at);
                act_arrs.push(r.actual_arrival_at);
                arr_delays.push(r.arrival_delay_sec);
                act_deps.push(r.actual_departure_at);
                dep_delays.push(r.departure_delay_sec);
                sched_rels.push(r.schedule_relationship);
                updated_ats.push(r.updated_at);
            }

            client
                .execute(
                    "INSERT INTO gtfs_history.stop_time_executions (
                        service_date, feed_id, trip_id, stop_sequence, stop_id,
                        scheduled_arrival_at, scheduled_departure_at,
                        actual_arrival_at, arrival_delay_sec,
                        actual_departure_at, departure_delay_sec,
                        schedule_relationship, updated_at
                     )
                     SELECT * FROM UNNEST(
                        $1::date[], $2::int2[], $3::text[], $4::int4[], $5::text[],
                        $6::timestamptz[], $7::timestamptz[],
                        $8::timestamptz[], $9::int4[],
                        $10::timestamptz[], $11::int4[],
                        $12::int2[], $13::timestamptz[]
                     )
                     ON CONFLICT (service_date, feed_id, trip_id, stop_sequence) DO UPDATE SET
                        scheduled_arrival_at   = COALESCE(gtfs_history.stop_time_executions.scheduled_arrival_at, EXCLUDED.scheduled_arrival_at),
                        scheduled_departure_at = COALESCE(gtfs_history.stop_time_executions.scheduled_departure_at, EXCLUDED.scheduled_departure_at),
                        actual_arrival_at      = COALESCE(EXCLUDED.actual_arrival_at, gtfs_history.stop_time_executions.actual_arrival_at),
                        arrival_delay_sec      = COALESCE(EXCLUDED.arrival_delay_sec, gtfs_history.stop_time_executions.arrival_delay_sec),
                        actual_departure_at    = COALESCE(EXCLUDED.actual_departure_at, gtfs_history.stop_time_executions.actual_departure_at),
                        departure_delay_sec    = COALESCE(EXCLUDED.departure_delay_sec, gtfs_history.stop_time_executions.departure_delay_sec),
                        schedule_relationship  = EXCLUDED.schedule_relationship,
                        updated_at             = GREATEST(gtfs_history.stop_time_executions.updated_at, EXCLUDED.updated_at)",
                    &[
                        &service_dates,
                        &feed_ids,
                        &trip_ids,
                        &stop_seqs,
                        &stop_ids,
                        &sched_arrs,
                        &sched_deps,
                        &act_arrs,
                        &arr_delays,
                        &act_deps,
                        &dep_delays,
                        &sched_rels,
                        &updated_ats,
                    ],
                )
                .await
                .context("upserting stop_time_executions batch")?;
        }
        Ok(())
    }
}

// --- GTFS Time & StopTimeEvent Helpers ---

/// Converts GTFS seconds-since-service-midnight into UTC using the GTFS "noon minus 12h" DST rule.
pub(crate) fn gtfs_sec_to_utc(service_date: NaiveDate, sec: i32, tz: Tz) -> Option<DateTime<Utc>> {
    let noon = service_date.and_hms_opt(12, 0, 0)?;
    let noon_local = tz.from_local_datetime(&noon).earliest()?;
    let service_midnight = noon_local - Duration::hours(12);
    Some((service_midnight + Duration::seconds(sec as i64)).with_timezone(&Utc))
}

/// Parses `start_date` ("YYYYMMDD") if provided, otherwise infers service_date in the feed timezone.
pub(crate) fn infer_service_date(
    start_date_str: Option<&str>,
    first_dep_sec: Option<i32>,
    now_utc: DateTime<Utc>,
    tz: Tz,
) -> NaiveDate {
    if let Some(s) = start_date_str {
        if let Ok(d) = NaiveDate::parse_from_str(s.trim(), "%Y%m%d") {
            return d;
        }
    }
    let local_now = now_utc.with_timezone(&tz);
    let local_date = local_now.date_naive();
    // Overnight trip running past midnight (e.g., 25:15:00 at 01:15 local time) belongs to yesterday
    if local_now.hour() < 5 && first_dep_sec.is_some_and(|s| s >= 86_400) {
        local_date - Duration::days(1)
    } else {
        local_date
    }
}

/// Parses "HH:MM:SS" or "HH:MM" (including hours >= 24) into seconds since service-day midnight.
pub(crate) fn parse_hhmmss_opt(s: &str) -> Option<i32> {
    let mut parts = s.trim().split(':');
    let h: i32 = parts.next()?.parse().ok()?;
    let m: i32 = parts.next()?.parse().ok()?;
    let sec: i32 = parts.next().and_then(|v| v.parse().ok()).unwrap_or(0);
    Some(h * 3600 + m * 60 + sec)
}

/// Derives `(actual_timestamp, delay_sec)` from a GTFS-RT StopTimeEvent + scheduled time.
fn resolve_event(
    event: Option<&crate::gtfs_rt::trip_update::StopTimeEvent>,
    scheduled: Option<DateTime<Utc>>,
    fallback_delay: Option<i32>,
) -> (Option<DateTime<Utc>>, Option<i32>) {
    let Some(ev) = event else {
        let act = match (scheduled, fallback_delay) {
            (Some(s), Some(d)) => Some(s + Duration::seconds(d as i64)),
            _ => None,
        };
        return (act, fallback_delay);
    };

    let explicit_time = ev.time.and_then(|t| DateTime::from_timestamp(t, 0));
    let explicit_delay = ev.delay;

    match (explicit_time, explicit_delay, scheduled) {
        (Some(t), Some(d), _) => (Some(t), Some(d)),
        (Some(t), None, Some(s)) => (Some(t), Some((t - s).num_seconds() as i32)),
        (Some(t), None, None) => (Some(t), None),
        (None, Some(d), Some(s)) => (Some(s + Duration::seconds(d as i64)), Some(d)),
        (None, Some(d), None) => (None, Some(d)),
        (None, None, Some(s)) => {
            let act = fallback_delay.map(|d| s + Duration::seconds(d as i64));
            (act, fallback_delay)
        }
        (None, None, None) => (None, fallback_delay),
    }
}