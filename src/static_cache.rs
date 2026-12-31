use crate::trip_key::CompositeLookup;
use anyhow::Result;
use chrono::NaiveDate;
use deadpool_postgres::Pool;
use moka::future::Cache;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct StaticStopTime {
    pub stop_sequence: i32,
    pub stop_id: String,
    pub arrival_sec: Option<i32>,
    pub departure_sec: Option<i32>,
}

#[derive(Debug, Clone)]
pub struct StaticTripSnapshot {
    pub route_id: String,
    pub route_short_name: Option<String>,
    pub route_type: i16,
    pub direction_id: Option<i16>,
    pub trip_headsign: Option<String>,
    pub block_id: Option<String>,
    pub stops: Vec<StaticStopTime>,
}

impl StaticTripSnapshot {
    pub fn first_departure_sec(&self) -> Option<i32> {
        self.stops
            .first()
            .and_then(|s| s.departure_sec.or(s.arrival_sec))
    }

    pub fn last_arrival_sec(&self) -> Option<i32> {
        self.stops
            .last()
            .and_then(|s| s.arrival_sec.or(s.departure_sec))
    }
}

#[derive(Clone)]
pub struct StaticTripCache {
    /// Caches `Option<Arc<StaticTripSnapshot>>` so unknown/ADDED trips are negative-cached briefly too.
    by_trip_id: Cache<(i16, String), Option<Arc<StaticTripSnapshot>>>,
    by_composite: Cache<(i16, CompositeLookup), Option<Arc<StaticTripSnapshot>>>,
}

impl StaticTripCache {
    pub fn new() -> Self {
        let by_trip_id = Cache::builder()
            .max_capacity(200_000)
            .time_to_live(Duration::from_secs(30 * 60)) // Refresh every 30 min (picks up daily static swaps)
            .build();
        let by_composite = Cache::builder()
            .max_capacity(200_000)
            .time_to_live(Duration::from_secs(30 * 60))
            .build();
        Self {
            by_trip_id,
            by_composite,
        }
    }

    /// Batch-resolves static trips by `trip_id`, querying PostgreSQL only for cache misses.
    pub async fn get_batch(
        &self,
        pool: &Pool,
        feed_id: i16,
        trip_ids: &[String],
    ) -> Result<HashMap<String, Arc<StaticTripSnapshot>>> {
        let mut found = HashMap::with_capacity(trip_ids.len());
        let mut missing = Vec::new();

        for tid in trip_ids {
            match self.by_trip_id.get(&(feed_id, tid.clone())).await {
                Some(Some(snap)) => {
                    found.insert(tid.clone(), snap);
                }
                Some(None) => {} // Known missing (e.g., ADDED trip)
                None => missing.push(tid.clone()),
            }
        }

        if missing.is_empty() {
            return Ok(found);
        }

        missing.sort();
        missing.dedup();

        let client = pool.get().await?;

        // 1. Fetch trip + route headers in one query
        let trip_rows = client
            .query(
                "SELECT t.trip_id, t.route_id, r.route_short_name, r.route_type,
                        t.direction_id, t.trip_headsign, t.block_id
                 FROM gtfs_static.trips t
                 JOIN gtfs_static.routes r
                   ON r.feed_id = t.feed_id AND r.route_id = t.route_id
                 WHERE t.feed_id = $1 AND t.trip_id = ANY($2)",
                &[&feed_id, &missing],
            )
            .await?;

        let mut builders: HashMap<String, StaticTripSnapshot> =
            HashMap::with_capacity(trip_rows.len());

        for r in trip_rows {
            let trip_id: String = r.get(0);
            builders.insert(
                trip_id,
                StaticTripSnapshot {
                    route_id: r.get(1),
                    route_short_name: r.get(2),
                    route_type: r.get(3),
                    direction_id: r.get(4),
                    trip_headsign: r.get(5),
                    block_id: r.get(6),
                    stops: Vec::new(),
                },
            );
        }

        // 2. Fetch ordered stop_times for the matched trips in one query
        if !builders.is_empty() {
            let matched_ids: Vec<String> = builders.keys().cloned().collect();
            let st_rows = client
                .query(
                    "SELECT trip_id, stop_sequence, stop_id, arrival_sec, departure_sec
                     FROM gtfs_static.stop_times
                     WHERE feed_id = $1 AND trip_id = ANY($2)
                     ORDER BY trip_id, stop_sequence ASC",
                    &[&feed_id, &matched_ids],
                )
                .await?;

            for r in st_rows {
                let trip_id: String = r.get(0);
                if let Some(snap) = builders.get_mut(&trip_id) {
                    snap.stops.push(StaticStopTime {
                        stop_sequence: r.get(1),
                        stop_id: r.get(2),
                        arrival_sec: r.get(3),
                        departure_sec: r.get(4),
                    });
                }
            }
        }

        // 3. Populate cache (including negative cache for missing/ADDED trips)
        for tid in missing {
            if let Some(snap) = builders.remove(&tid) {
                let arc = Arc::new(snap);
                self.by_trip_id
                    .insert((feed_id, tid.clone()), Some(arc.clone()))
                    .await;
                found.insert(tid, arc);
            } else {
                self.by_trip_id.insert((feed_id, tid), None).await;
            }
        }

        Ok(found)
    }

    /// Batch-resolves static trips by `(service_date, route_id, direction_id, start_time_sec)`,
    /// matching only services active on `service_date` (via `calendar` + `calendar_dates`).
    pub async fn get_batch_composite(
        &self,
        pool: &Pool,
        feed_id: i16,
        keys: &[CompositeLookup],
    ) -> Result<HashMap<CompositeLookup, Arc<StaticTripSnapshot>>> {
        let mut found = HashMap::with_capacity(keys.len());
        let mut missing_set: HashMap<CompositeLookup, ()> = HashMap::new();

        for key in keys {
            match self.by_composite.get(&(feed_id, key.clone())).await {
                Some(Some(snap)) => {
                    found.insert(key.clone(), snap);
                }
                Some(None) => {}
                None => {
                    missing_set.insert(key.clone(), ());
                }
            }
        }

        if missing_set.is_empty() {
            return Ok(found);
        }

        let missing: Vec<CompositeLookup> = missing_set.into_keys().collect();
        let req_dates: Vec<NaiveDate> = missing.iter().map(|k| k.service_date).collect();
        let req_routes: Vec<&str> = missing.iter().map(|k| k.route_id.as_str()).collect();
        let req_dirs: Vec<i16> = missing.iter().map(|k| k.direction_id).collect();
        let req_starts: Vec<i32> = missing.iter().map(|k| k.start_time_sec).collect();

        let client = pool.get().await?;

        // 1. Resolve matching static trips active on each requested service_date
        let trip_rows = client
            .query(
                "WITH req AS (
                    SELECT DISTINCT * FROM UNNEST(
                        $2::date[], $3::text[], $4::int2[], $5::int4[]
                    ) AS r(service_date, route_id, direction_id, start_time_sec)
                 ),
                 req_dates AS (
                    SELECT DISTINCT service_date FROM req
                 ),
                 active_services AS (
                    (
                        SELECT d.service_date, c.service_id
                        FROM req_dates d
                        JOIN gtfs_static.calendar c
                          ON c.feed_id = $1
                         AND d.service_date BETWEEN c.start_date AND c.end_date
                         AND CASE EXTRACT(ISODOW FROM d.service_date)
                               WHEN 1 THEN c.monday
                               WHEN 2 THEN c.tuesday
                               WHEN 3 THEN c.wednesday
                               WHEN 4 THEN c.thursday
                               WHEN 5 THEN c.friday
                               WHEN 6 THEN c.saturday
                               WHEN 7 THEN c.sunday
                             END = TRUE
                        UNION
                        SELECT cd.service_date, cd.service_id
                        FROM gtfs_static.calendar_dates cd
                        JOIN req_dates d ON d.service_date = cd.service_date
                        WHERE cd.feed_id = $1 AND cd.exception_type = 1
                    )
                    EXCEPT
                    SELECT cd.service_date, cd.service_id
                    FROM gtfs_static.calendar_dates cd
                    JOIN req_dates d ON d.service_date = cd.service_date
                    WHERE cd.feed_id = $1 AND cd.exception_type = 2
                 )
                 SELECT DISTINCT ON (req.service_date, req.route_id, req.direction_id, req.start_time_sec)
                        req.service_date, req.route_id, req.direction_id, req.start_time_sec,
                        t.trip_id, r.route_short_name, r.route_type,
                        t.direction_id, t.trip_headsign, t.block_id
                 FROM req
                 JOIN active_services s
                   ON s.service_date = req.service_date
                 JOIN gtfs_static.trips t
                   ON t.feed_id = $1
                  AND t.route_id = req.route_id
                  AND COALESCE(t.direction_id, -1) = req.direction_id
                  AND t.start_time_sec = req.start_time_sec
                  AND t.service_id = s.service_id
                 JOIN gtfs_static.routes r
                   ON r.feed_id = t.feed_id AND r.route_id = t.route_id
                 ORDER BY req.service_date, req.route_id, req.direction_id, req.start_time_sec, t.trip_id",
                &[&feed_id, &req_dates, &req_routes, &req_dirs, &req_starts],
            )
            .await?;

        let mut builders: HashMap<CompositeLookup, StaticTripSnapshot> =
            HashMap::with_capacity(trip_rows.len());
        let mut static_tid_to_keys: HashMap<String, Vec<CompositeLookup>> =
            HashMap::with_capacity(trip_rows.len());

        for r in trip_rows {
            let key = CompositeLookup {
                service_date: r.get(0),
                route_id: r.get(1),
                direction_id: r.get(2),
                start_time_sec: r.get(3),
            };
            let static_trip_id: String = r.get(4);

            builders.insert(
                key.clone(),
                StaticTripSnapshot {
                    route_id: key.route_id.clone(),
                    route_short_name: r.get(5),
                    route_type: r.get(6),
                    direction_id: r.get(7),
                    trip_headsign: r.get(8),
                    block_id: r.get(9),
                    stops: Vec::new(),
                },
            );
            static_tid_to_keys
                .entry(static_trip_id)
                .or_default()
                .push(key);
        }

        // 2. Fetch ordered stop_times for all matched static trip_ids in one query
        if !static_tid_to_keys.is_empty() {
            let matched_tids: Vec<String> = static_tid_to_keys.keys().cloned().collect();
            let st_rows = client
                .query(
                    "SELECT trip_id, stop_sequence, stop_id, arrival_sec, departure_sec
                     FROM gtfs_static.stop_times
                     WHERE feed_id = $1 AND trip_id = ANY($2)
                     ORDER BY trip_id, stop_sequence ASC",
                    &[&feed_id, &matched_tids],
                )
                .await?;

            for r in st_rows {
                let static_tid: String = r.get(0);
                let st = StaticStopTime {
                    stop_sequence: r.get(1),
                    stop_id: r.get(2),
                    arrival_sec: r.get(3),
                    departure_sec: r.get(4),
                };
                if let Some(linked_keys) = static_tid_to_keys.get(&static_tid) {
                    for k in linked_keys {
                        if let Some(snap) = builders.get_mut(k) {
                            snap.stops.push(st.clone());
                        }
                    }
                }
            }
        }

        // 3. Populate cache (including negative cache for unmatched/ADDED trips)
        for key in missing {
            if let Some(snap) = builders.remove(&key) {
                let arc = Arc::new(snap);
                self.by_composite
                    .insert((feed_id, key.clone()), Some(arc.clone()))
                    .await;
                found.insert(key, arc);
            } else {
                self.by_composite.insert((feed_id, key), None).await;
            }
        }

        Ok(found)
    }
}