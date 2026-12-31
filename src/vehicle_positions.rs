use crate::auth::{HeaderAuthConfig, SecretResolver};
use crate::gtfs_rt::FeedMessage;
use crate::static_cache::{StaticTripCache, StaticTripSnapshot};
use crate::trip_key::{CompositeLookup, TripKeyMode};
use crate::trip_updates::{gtfs_sec_to_utc, infer_service_date};
use anyhow::{Context, Result};
use chrono::{DateTime, Duration, NaiveDate, Utc};
use chrono_tz::Tz;
use deadpool_postgres::Pool;
use moka::sync::Cache as SyncCache;
use prost::Message;
use redis::aio::ConnectionManager;
use serde::Serialize;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration as StdDuration;
use tracing::{debug, warn};

const INSERT_CHUNK_SIZE: usize = 5_000;
const TILE38_TTL_SECS: usize = 300; // Auto-expire offline vehicles after 5 minutes

#[derive(Debug, Clone)]
pub struct VehicleFeedConfig {
    pub feed_id: i16,
    pub slug: String,
    pub timezone: Tz,
    pub vehicle_pos_url: String,
    pub auth_headers: HeaderAuthConfig,
    pub trip_key_mode: TripKeyMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LastSeenPos {
    recorded_ts: i64,
    lat_e6: i32,
    lon_e6: i32,
    stop_seq: Option<i32>,
    status: Option<i16>,
    wall_ts: i64,
}

#[derive(Debug)]
struct VehiclePosRow {
    recorded_at: DateTime<Utc>,
    feed_id: i16,
    vehicle_id: String,
    vehicle_label: Option<String>,
    vehicle_license_plate: Option<String>,
    trip_id: Option<String>,
    service_date: Option<NaiveDate>,
    route_id: Option<String>,
    direction_id: Option<i16>,
    lat: f64,
    lon: f64,
    bearing: Option<f32>,
    speed_mps: Option<f32>,
    odometer: Option<f64>,
    current_stop_sequence: Option<i32>,
    stop_id: Option<String>,
    current_status: Option<i16>,
    congestion_level: Option<i16>,
    occupancy_status: Option<i16>,
    occupancy_percentage: Option<i16>,
}

#[derive(Debug)]
struct TripVehicleBackfill {
    service_date: NaiveDate,
    feed_id: i16,
    trip_id: String,
    route_id: Option<String>,
    route_short_name: Option<String>,
    route_type: Option<i16>,
    direction_id: Option<i16>,
    trip_headsign: Option<String>,
    block_id: Option<String>,
    scheduled_start_at: Option<DateTime<Utc>>,
    scheduled_end_at: Option<DateTime<Utc>>,
    vehicle_id: String,
    vehicle_label: Option<String>,
    vehicle_license_plate: Option<String>,
    observed_at: DateTime<Utc>,
}

#[derive(Serialize)]
struct Tile38Feature<'a> {
    #[serde(rename = "type")]
    feature_type: &'static str,
    geometry: Tile38Point,
    properties: Tile38Props<'a>,
}

#[derive(Serialize)]
struct Tile38Point {
    #[serde(rename = "type")]
    geom_type: &'static str,
    coordinates: [f64; 2], // GeoJSON order: [lon, lat]
}

#[derive(Serialize)]
struct Tile38Props<'a> {
    feed_id: i16,
    vehicle_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    label: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    license_plate: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    trip_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    service_date: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    route_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    route_short_name: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    route_type: Option<i16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    direction_id: Option<i16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    trip_headsign: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    block_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bearing: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    speed_mps: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stop_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    current_stop_sequence: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    current_status: Option<i16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    occupancy_status: Option<i16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    occupancy_percentage: Option<i16>,
    recorded_at: i64,
}

struct Tile38Payload {
    vehicle_id: String,
    route_type_field: i16, // -1 when unknown
    geojson: String,
}

pub struct VehiclePositionsWorker {
    feed: VehicleFeedConfig,
    http: reqwest::Client,
    pool: Pool,
    tile38: Option<ConnectionManager>,
    secrets: SecretResolver,
    static_cache: StaticTripCache,

    /// Tracks last-persisted GPS state per vehicle to avoid redundant 10s Postgres inserts.
    last_seen: HashMap<String, LastSeenPos>,
    /// Tracks `(service_date, trip_id, vehicle_id)` already linked in `trip_executions`.
    linked_trips: SyncCache<(NaiveDate, String, String), ()>,
    last_header_ts: Option<u64>,
    poll_count: u64,
}

impl VehiclePositionsWorker {
    pub fn new(
        feed: VehicleFeedConfig,
        http: reqwest::Client,
        pool: Pool,
        tile38: Option<ConnectionManager>,
        secrets: SecretResolver,
        static_cache: StaticTripCache,
    ) -> Self {
        let linked_trips = SyncCache::builder()
            .max_capacity(50_000)
            .time_to_live(StdDuration::from_secs(12 * 3600))
            .build();

        Self {
            feed,
            http,
            pool,
            tile38,
            secrets,
            static_cache,
            last_seen: HashMap::with_capacity(2_048),
            linked_trips,
            last_header_ts: None,
            poll_count: 0,
        }
    }

    /// Executes one 10-second poll cycle: fetch -> decode -> enrich -> Tile38 + Postgres.
    pub async fn poll_once(&mut self) -> Result<()> {
        let headers = self
            .secrets
            .resolve_headers(&self.feed.auth_headers)
            .await
            .with_context(|| format!("resolving auth headers for '{}'", self.feed.slug))?;

        let resp = self
            .http
            .get(&self.feed.vehicle_pos_url)
            .headers(headers)
            .send()
            .await
            .context("fetching VehiclePositions feed")?
            .error_for_status()?;

        let bytes = resp.bytes().await.context("reading VehiclePositions body")?;
        let feed_msg = FeedMessage::decode(bytes).context("decoding GTFS-RT protobuf")?;

        let now_utc = Utc::now();
        let header_ts = feed_msg.header.timestamp;
        let feed_unchanged = header_ts.is_some() && self.last_header_ts == header_ts;
        if let Some(ts) = header_ts {
            self.last_header_ts = Some(ts);
        }

        let feed_time = header_ts
            .and_then(|ts| DateTime::from_timestamp(ts as i64, 0))
            .filter(|&t| t >= now_utc - Duration::hours(24) && t <= now_utc + Duration::minutes(5))
            .unwrap_or(now_utc);

        // Batch-resolve static trip metadata according to this feed's trip_key_mode
        let mut static_by_tid: HashMap<String, Arc<StaticTripSnapshot>> = HashMap::new();
        let mut static_by_comp: HashMap<CompositeLookup, Arc<StaticTripSnapshot>> = HashMap::new();

        match self.feed.trip_key_mode {
            TripKeyMode::TripId => {
                let trip_ids: Vec<String> = feed_msg
                    .entity
                    .iter()
                    .filter_map(|e| e.vehicle.as_ref()?.trip.as_ref()?.trip_id.clone())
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
                        let td = e.vehicle.as_ref()?.trip.as_ref()?;
                        CompositeLookup::from_descriptor(td, feed_time, self.feed.timezone)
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

        let mut pg_rows: HashMap<(DateTime<Utc>, String), VehiclePosRow> =
            HashMap::with_capacity(feed_msg.entity.len());
        let mut tile38_batch: Vec<Tile38Payload> = Vec::with_capacity(feed_msg.entity.len());
        let mut trip_backfills: HashMap<(NaiveDate, String), TripVehicleBackfill> = HashMap::new();

        let today_utc = now_utc.date_naive();
        let min_service_date = today_utc - Duration::days(2);
        let max_service_date = today_utc + Duration::days(2);
        let wall_ts = now_utc.timestamp();

        for entity in &feed_msg.entity {
            let Some(vp) = &entity.vehicle else { continue };
            let Some(pos) = &vp.position else { continue };

            let lat = pos.latitude as f64;
            let lon = pos.longitude as f64;
            if !is_valid_coord(lat, lon) {
                continue;
            }

            // Fallback chain for vehicle identifier: vehicle.id -> vehicle.label -> entity.id
            let vehicle_desc = vp.vehicle.as_ref();
            let Some(vehicle_id) = vehicle_desc
                .and_then(|v| v.id.as_deref())
                .filter(|s| !s.is_empty())
                .or_else(|| vehicle_desc.and_then(|v| v.label.as_deref()).filter(|s| !s.is_empty()))
                .or_else(|| (!entity.id.is_empty()).then_some(entity.id.as_str()))
                .map(ToOwned::to_owned)
            else {
                continue;
            };

            let vehicle_label = vehicle_desc
                .and_then(|v| v.label.clone())
                .filter(|s| !s.is_empty());
            let vehicle_plate = vehicle_desc
                .and_then(|v| v.license_plate.clone())
                .filter(|s| !s.is_empty());

            // Clamp bogus GPS device clocks to `feed_time` so partition routing always succeeds
            let recorded_at = vp
                .timestamp
                .and_then(|ts| DateTime::from_timestamp(ts as i64, 0))
                .filter(|&t| {
                    t >= now_utc - Duration::hours(24) && t <= now_utc + Duration::minutes(5)
                })
                .unwrap_or(feed_time);

            let trip_desc = vp.trip.as_ref();
            let (trip_id, service_date, static_snap) = match (self.feed.trip_key_mode, trip_desc) {
                (TripKeyMode::TripId, Some(td)) => {
                    let tid = td.trip_id.clone().filter(|s| !s.is_empty());
                    let snap = tid.as_deref().and_then(|id| static_by_tid.get(id));
                    let sdate = tid.as_ref().map(|_| {
                        infer_service_date(
                            td.start_date.as_deref(),
                            snap.and_then(|s| s.first_departure_sec()),
                            feed_time,
                            self.feed.timezone,
                        )
                    });
                    (tid, sdate, snap)
                }
                (TripKeyMode::Composite, Some(td)) => {
                    if let Some(key) =
                        CompositeLookup::from_descriptor(td, feed_time, self.feed.timezone)
                    {
                        let snap = static_by_comp.get(&key);
                        (Some(key.canonical_id()), Some(key.service_date), snap)
                    } else {
                        (None, None, None)
                    }
                }
                (_, None) => (None, None, None),
            };

            let route_id = static_snap
                .map(|s| s.route_id.clone())
                .or_else(|| {
                    trip_desc
                        .and_then(|t| t.route_id.clone())
                        .filter(|s| !s.is_empty())
                });

            let direction_id = trip_desc
                .and_then(|t| t.direction_id.map(|d| d as i16))
                .or_else(|| static_snap.and_then(|s| s.direction_id));

            let current_stop_sequence = vp.current_stop_sequence.map(|s| s as i32);
            let stop_id = vp.stop_id.clone().filter(|s| !s.is_empty());
            let current_status = vp.current_status.map(|s| s as i16);
            let congestion_level = vp.congestion_level.map(|c| c as i16);
            let occupancy_status = vp.occupancy_status.map(|o| o as i16);
            let occupancy_percentage = vp.occupancy_percentage.map(|p| p.min(255) as i16);

            // 1. Always enqueue for Tile38 live map (keeps 5-minute TTL alive even when stationary)
            if self.tile38.is_some() {
                let feature = Tile38Feature {
                    feature_type: "Feature",
                    geometry: Tile38Point {
                        geom_type: "Point",
                        coordinates: [lon, lat],
                    },
                    properties: Tile38Props {
                        feed_id: self.feed.feed_id,
                        vehicle_id: &vehicle_id,
                        label: vehicle_label.as_deref(),
                        license_plate: vehicle_plate.as_deref(),
                        trip_id: trip_id.as_deref(),
                        service_date: service_date.map(|d| d.format("%Y-%m-%d").to_string()),
                        route_id: route_id.as_deref(),
                        route_short_name: static_snap.and_then(|s| s.route_short_name.as_deref()),
                        route_type: static_snap.map(|s| s.route_type),
                        direction_id,
                        trip_headsign: static_snap.and_then(|s| s.trip_headsign.as_deref()),
                        block_id: static_snap.and_then(|s| s.block_id.as_deref()),
                        bearing: pos.bearing,
                        speed_mps: pos.speed,
                        stop_id: stop_id.as_deref(),
                        current_stop_sequence,
                        current_status,
                        occupancy_status,
                        occupancy_percentage,
                        recorded_at: recorded_at.timestamp(),
                    },
                };

                if let Ok(geojson) = serde_json::to_string(&feature) {
                    tile38_batch.push(Tile38Payload {
                        vehicle_id: vehicle_id.clone(),
                        route_type_field: static_snap.map(|s| s.route_type).unwrap_or(-1),
                        geojson,
                    });
                }
            }

            // 2. Skip PostgreSQL write if upstream feed or individual vehicle GPS hasn't moved/changed
            let current_state = LastSeenPos {
                recorded_ts: recorded_at.timestamp(),
                lat_e6: (lat * 1_000_000.0).round() as i32,
                lon_e6: (lon * 1_000_000.0).round() as i32,
                stop_seq: current_stop_sequence,
                status: current_status,
                wall_ts,
            };

            let changed = match self.last_seen.get(&vehicle_id) {
                Some(prev) => {
                    prev.recorded_ts != current_state.recorded_ts
                        || prev.lat_e6 != current_state.lat_e6
                        || prev.lon_e6 != current_state.lon_e6
                        || prev.stop_seq != current_state.stop_seq
                        || prev.status != current_state.status
                }
                None => true,
            };

            if !feed_unchanged && changed {
                self.last_seen.insert(vehicle_id.clone(), current_state);

                pg_rows.insert(
                    (recorded_at, vehicle_id.clone()),
                    VehiclePosRow {
                        recorded_at,
                        feed_id: self.feed.feed_id,
                        vehicle_id: vehicle_id.clone(),
                        vehicle_label: vehicle_label.clone(),
                        vehicle_license_plate: vehicle_plate.clone(),
                        trip_id: trip_id.clone(),
                        service_date,
                        route_id: route_id.clone(),
                        direction_id,
                        lat,
                        lon,
                        bearing: pos.bearing,
                        speed_mps: pos.speed,
                        odometer: pos.odometer,
                        current_stop_sequence,
                        stop_id,
                        current_status,
                        congestion_level,
                        occupancy_status,
                        occupancy_percentage,
                    },
                );
            }

            // 3. Backfill vehicle_id -> trip_executions once per (service_date, trip_id, vehicle_id)
            if let (Some(tid), Some(sdate)) = (&trip_id, service_date) {
                if sdate >= min_service_date && sdate <= max_service_date {
                    let link_key = (sdate, tid.clone(), vehicle_id.clone());
                    if !self.linked_trips.contains_key(&link_key) {
                        self.linked_trips.insert(link_key, ());

                        let scheduled_start_at = static_snap
                            .and_then(|s| s.first_departure_sec())
                            .and_then(|sec| gtfs_sec_to_utc(sdate, sec, self.feed.timezone));
                        let scheduled_end_at = static_snap
                            .and_then(|s| s.last_arrival_sec())
                            .and_then(|sec| gtfs_sec_to_utc(sdate, sec, self.feed.timezone));

                        trip_backfills.insert(
                            (sdate, tid.clone()),
                            TripVehicleBackfill {
                                service_date: sdate,
                                feed_id: self.feed.feed_id,
                                trip_id: tid.clone(),
                                route_id,
                                route_short_name: static_snap
                                    .and_then(|s| s.route_short_name.clone()),
                                route_type: static_snap.map(|s| s.route_type),
                                direction_id,
                                trip_headsign: static_snap.and_then(|s| s.trip_headsign.clone()),
                                block_id: static_snap.and_then(|s| s.block_id.clone()),
                                scheduled_start_at,
                                scheduled_end_at,
                                vehicle_id,
                                vehicle_label,
                                vehicle_license_plate: vehicle_plate,
                                observed_at: recorded_at,
                            },
                        );
                    }
                }
            }
        }

        // Flush Tile38 live map cache (non-fatal if Tile38 is briefly restarting)
        let tile38_count = tile38_batch.len();
        if let Err(err) = self.push_tile38(&tile38_batch).await {
            warn!(
                feed = %self.feed.slug,
                "Tile38 update failed (Postgres still proceeding): {err:#}"
            );
        }

        // Flush deduplicated positions + newly linked trips to PostgreSQL
        let pg_batch: Vec<VehiclePosRow> = pg_rows.into_values().collect();
        let pg_count = pg_batch.len();
        self.insert_vehicle_positions(&pg_batch).await?;

        let backfill_batch: Vec<TripVehicleBackfill> = trip_backfills.into_values().collect();
        let backfill_count = backfill_batch.len();
        self.backfill_trip_vehicles(&backfill_batch).await?;

        // Periodically evict stale vehicles from in-memory dedup map
        self.poll_count += 1;
        if self.poll_count % 360 == 0 || self.last_seen.len() > 25_000 {
            self.last_seen.retain(|_, v| wall_ts - v.wall_ts < 3600);
        }

        if pg_count > 0 || backfill_count > 0 {
            debug!(
                feed = %self.feed.slug,
                live_tile38 = tile38_count,
                pg_inserted = pg_count,
                trips_linked = backfill_count,
                "Synced VehiclePositions"
            );
        }
        Ok(())
    }

    /// Writes all active vehicles into the unified Tile38 `vehicles` collection (Option 1),
    /// namespaced by `{feed_id}:{vehicle_id}` with `feed_id` and `route_type` numeric fields.
    async fn push_tile38(&mut self, batch: &[Tile38Payload]) -> Result<()> {
        let Some(conn) = self.tile38.as_mut() else {
            return Ok(());
        };
        if batch.is_empty() {
            return Ok(());
        }

        let mut pipe = redis::pipe();
        for item in batch {
            let key = format!("{}:{}", self.feed.feed_id, item.vehicle_id);
            pipe.cmd("SET")
                .arg("vehicles")
                .arg(&key)
                .arg("FIELD")
                .arg("feed_id")
                .arg(self.feed.feed_id)
                .arg("FIELD")
                .arg("route_type")
                .arg(item.route_type_field)
                .arg("EX")
                .arg(TILE38_TTL_SECS)
                .arg("OBJECT")
                .arg(&item.geojson)
                .ignore();
        }

        pipe.query_async::<()>(conn).await?;
        Ok(())
    }

    async fn insert_vehicle_positions(&self, rows: &[VehiclePosRow]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let client = self.pool.get().await?;

        for chunk in rows.chunks(INSERT_CHUNK_SIZE) {
            let n = chunk.len();
            let mut recorded_ats = Vec::with_capacity(n);
            let mut feed_ids = Vec::with_capacity(n);
            let mut vehicle_ids = Vec::with_capacity(n);
            let mut vehicle_labels = Vec::with_capacity(n);
            let mut vehicle_plates = Vec::with_capacity(n);
            let mut trip_ids = Vec::with_capacity(n);
            let mut service_dates = Vec::with_capacity(n);
            let mut route_ids = Vec::with_capacity(n);
            let mut direction_ids = Vec::with_capacity(n);
            let mut lats = Vec::with_capacity(n);
            let mut lons = Vec::with_capacity(n);
            let mut bearings = Vec::with_capacity(n);
            let mut speeds = Vec::with_capacity(n);
            let mut odometers = Vec::with_capacity(n);
            let mut stop_seqs = Vec::with_capacity(n);
            let mut stop_ids = Vec::with_capacity(n);
            let mut statuses = Vec::with_capacity(n);
            let mut congestions = Vec::with_capacity(n);
            let mut occupancies = Vec::with_capacity(n);
            let mut occ_pcts = Vec::with_capacity(n);

            for r in chunk {
                recorded_ats.push(r.recorded_at);
                feed_ids.push(r.feed_id);
                vehicle_ids.push(r.vehicle_id.as_str());
                vehicle_labels.push(r.vehicle_label.as_deref());
                vehicle_plates.push(r.vehicle_license_plate.as_deref());
                trip_ids.push(r.trip_id.as_deref());
                service_dates.push(r.service_date);
                route_ids.push(r.route_id.as_deref());
                direction_ids.push(r.direction_id);
                lats.push(r.lat);
                lons.push(r.lon);
                bearings.push(r.bearing);
                speeds.push(r.speed_mps);
                odometers.push(r.odometer);
                stop_seqs.push(r.current_stop_sequence);
                stop_ids.push(r.stop_id.as_deref());
                statuses.push(r.current_status);
                congestions.push(r.congestion_level);
                occupancies.push(r.occupancy_status);
                occ_pcts.push(r.occupancy_percentage);
            }

            client
                .execute(
                    "INSERT INTO gtfs_history.vehicle_positions (
                        recorded_at, feed_id, vehicle_id, vehicle_label, vehicle_license_plate,
                        trip_id, service_date, route_id, direction_id,
                        lat, lon, bearing, speed_mps, odometer,
                        current_stop_sequence, stop_id, current_status,
                        congestion_level, occupancy_status, occupancy_percentage
                     )
                     SELECT * FROM UNNEST(
                        $1::timestamptz[], $2::int2[], $3::text[], $4::text[], $5::text[],
                        $6::text[], $7::date[], $8::text[], $9::int2[],
                        $10::float8[], $11::float8[], $12::float4[], $13::float4[], $14::float8[],
                        $15::int4[], $16::text[], $17::int2[],
                        $18::int2[], $19::int2[], $20::int2[]
                     )
                     ON CONFLICT (recorded_at, feed_id, vehicle_id) DO NOTHING",
                    &[
                        &recorded_ats,
                        &feed_ids,
                        &vehicle_ids,
                        &vehicle_labels,
                        &vehicle_plates,
                        &trip_ids,
                        &service_dates,
                        &route_ids,
                        &direction_ids,
                        &lats,
                        &lons,
                        &bearings,
                        &speeds,
                        &odometers,
                        &stop_seqs,
                        &stop_ids,
                        &statuses,
                        &congestions,
                        &occupancies,
                        &occ_pcts,
                    ],
                )
                .await
                .context("inserting vehicle_positions batch")?;
        }
        Ok(())
    }

    async fn backfill_trip_vehicles(&self, rows: &[TripVehicleBackfill]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let client = self.pool.get().await?;

        let n = rows.len();
        let mut service_dates = Vec::with_capacity(n);
        let mut feed_ids = Vec::with_capacity(n);
        let mut trip_ids = Vec::with_capacity(n);
        let mut route_ids = Vec::with_capacity(n);
        let mut route_short_names = Vec::with_capacity(n);
        let mut route_types = Vec::with_capacity(n);
        let mut direction_ids = Vec::with_capacity(n);
        let mut trip_headsigns = Vec::with_capacity(n);
        let mut block_ids = Vec::with_capacity(n);
        let mut scheduled_starts = Vec::with_capacity(n);
        let mut scheduled_ends = Vec::with_capacity(n);
        let mut vehicle_ids = Vec::with_capacity(n);
        let mut vehicle_labels = Vec::with_capacity(n);
        let mut vehicle_plates = Vec::with_capacity(n);
        let mut observed_ats = Vec::with_capacity(n);

        for r in rows {
            service_dates.push(r.service_date);
            feed_ids.push(r.feed_id);
            trip_ids.push(r.trip_id.as_str());
            route_ids.push(r.route_id.as_deref());
            route_short_names.push(r.route_short_name.as_deref());
            route_types.push(r.route_type);
            direction_ids.push(r.direction_id);
            trip_headsigns.push(r.trip_headsign.as_deref());
            block_ids.push(r.block_id.as_deref());
            scheduled_starts.push(r.scheduled_start_at);
            scheduled_ends.push(r.scheduled_end_at);
            vehicle_ids.push(r.vehicle_id.as_str());
            vehicle_labels.push(r.vehicle_label.as_deref());
            vehicle_plates.push(r.vehicle_license_plate.as_deref());
            observed_ats.push(r.observed_at);
        }

        client
            .execute(
                "INSERT INTO gtfs_history.trip_executions (
                    service_date, feed_id, trip_id,
                    route_id, route_short_name, route_type, direction_id,
                    trip_headsign, block_id, scheduled_start_at, scheduled_end_at,
                    schedule_relationship, vehicle_id, vehicle_label,
                    vehicle_license_plate, last_rt_update_at
                 )
                 SELECT
                    u.service_date, u.feed_id, u.trip_id,
                    u.route_id, u.route_short_name, u.route_type, u.direction_id,
                    u.trip_headsign, u.block_id, u.scheduled_start_at, u.scheduled_end_at,
                    0::int2, u.vehicle_id, u.vehicle_label,
                    u.vehicle_license_plate, u.observed_at
                 FROM UNNEST(
                    $1::date[], $2::int2[], $3::text[],
                    $4::text[], $5::text[], $6::int2[], $7::int2[],
                    $8::text[], $9::text[], $10::timestamptz[], $11::timestamptz[],
                    $12::text[], $13::text[], $14::text[], $15::timestamptz[]
                 ) AS u(
                    service_date, feed_id, trip_id,
                    route_id, route_short_name, route_type, direction_id,
                    trip_headsign, block_id, scheduled_start_at, scheduled_end_at,
                    vehicle_id, vehicle_label, vehicle_license_plate, observed_at
                 )
                 ON CONFLICT (service_date, feed_id, trip_id) DO UPDATE SET
                    route_id              = COALESCE(gtfs_history.trip_executions.route_id, EXCLUDED.route_id),
                    route_short_name      = COALESCE(gtfs_history.trip_executions.route_short_name, EXCLUDED.route_short_name),
                    route_type            = COALESCE(gtfs_history.trip_executions.route_type, EXCLUDED.route_type),
                    direction_id          = COALESCE(gtfs_history.trip_executions.direction_id, EXCLUDED.direction_id),
                    trip_headsign         = COALESCE(gtfs_history.trip_executions.trip_headsign, EXCLUDED.trip_headsign),
                    block_id              = COALESCE(gtfs_history.trip_executions.block_id, EXCLUDED.block_id),
                    scheduled_start_at    = COALESCE(gtfs_history.trip_executions.scheduled_start_at, EXCLUDED.scheduled_start_at),
                    scheduled_end_at      = COALESCE(gtfs_history.trip_executions.scheduled_end_at, EXCLUDED.scheduled_end_at),
                    vehicle_id            = EXCLUDED.vehicle_id,
                    vehicle_label         = COALESCE(EXCLUDED.vehicle_label, gtfs_history.trip_executions.vehicle_label),
                    vehicle_license_plate = COALESCE(EXCLUDED.vehicle_license_plate, gtfs_history.trip_executions.vehicle_license_plate),
                    last_rt_update_at     = GREATEST(gtfs_history.trip_executions.last_rt_update_at, EXCLUDED.last_rt_update_at)",
                &[
                    &service_dates,
                    &feed_ids,
                    &trip_ids,
                    &route_ids,
                    &route_short_names,
                    &route_types,
                    &direction_ids,
                    &trip_headsigns,
                    &block_ids,
                    &scheduled_starts,
                    &scheduled_ends,
                    &vehicle_ids,
                    &vehicle_labels,
                    &vehicle_plates,
                    &observed_ats,
                ],
            )
            .await
            .context("backfilling trip_executions vehicles")?;

        Ok(())
    }
}

fn is_valid_coord(lat: f64, lon: f64) -> bool {
    lat.is_finite()
        && lon.is_finite()
        && (-90.0..=90.0).contains(&lat)
        && (-180.0..=180.0).contains(&lon)
        && !(lat == 0.0 && lon == 0.0)
}