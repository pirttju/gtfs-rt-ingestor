use anyhow::Result;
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
    cache: Cache<(i16, String), Option<Arc<StaticTripSnapshot>>>,
}

impl StaticTripCache {
    pub fn new() -> Self {
        let cache = Cache::builder()
            .max_capacity(200_000)
            .time_to_live(Duration::from_secs(30 * 60)) // Refresh every 30 min (picks up daily static swaps)
            .build();
        Self { cache }
    }

    /// Resolves a batch of `trip_id`s for a feed, querying PostgreSQL only for cache misses.
    pub async fn get_batch(
        &self,
        pool: &Pool,
        feed_id: i16,
        trip_ids: &[String],
    ) -> Result<HashMap<String, Arc<StaticTripSnapshot>>> {
        let mut found = HashMap::with_capacity(trip_ids.len());
        let mut missing = Vec::new();

        for tid in trip_ids {
            match self.cache.get(&(feed_id, tid.clone())).await {
                Some(Some(snap)) => {
                    found.insert(tid.clone(), snap);
                }
                Some(None) => {} // Known missing (e.g. ADDED trip)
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
                self.cache.insert((feed_id, tid.clone()), Some(arc.clone())).await;
                found.insert(tid, arc);
            } else {
                self.cache.insert((feed_id, tid), None).await;
            }
        }

        Ok(found)
    }
}