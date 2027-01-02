mod auth;
mod http_limiter;
mod partitions;
mod service_alerts;
mod static_cache;
mod trip_key;
mod trip_updates;
mod vehicle_positions;

pub mod gtfs_rt {
    include!(concat!(env!("OUT_DIR"), "/transit_realtime.rs"));
}

use anyhow::{Context, Result};
use auth::{FeedAuthConfig, FeedEndpoint, SecretResolver};
use chrono_tz::Tz;
use deadpool_postgres::{Config, Pool, Runtime};
use http_limiter::{host_key, RateLimitedHttp};
use redis::aio::ConnectionManager;
use service_alerts::{AlertFeedConfig, ServiceAlertsWorker};
use static_cache::StaticTripCache;
use std::collections::HashMap;
use std::time::Duration;
use tokio::signal;
use tokio::sync::watch;
use tokio_postgres::types::Json;
use tokio_postgres::NoTls;
use tracing::{error, info, warn};
use trip_key::TripKeyMode;
use trip_updates::{RtFeedConfig, TripUpdatesWorker};
use vehicle_positions::{VehicleFeedConfig, VehiclePositionsWorker};

struct ActiveFeed {
    feed_id: i16,
    slug: String,
    timezone: Tz,
    trip_updates_url: Option<String>,
    vehicle_pos_url: Option<String>,
    alerts_url: Option<String>,
    auth: FeedAuthConfig,
    trip_key_mode: TripKeyMode,
    trip_updates_interval_secs: Option<i32>,
    vehicle_pos_interval_secs: Option<i32>,
    alerts_interval_secs: Option<i32>,
}

fn env_u64(key: &str, default: u64, min: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(default)
        .max(min)
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "gtfs_rt_ingestor=info".into()),
        )
        .init();

    // 1. Configurable intervals & per-host rate limits
    let default_tu_secs = env_u64("TRIP_UPDATES_INTERVAL_SECS", 60, 5);
    let default_vp_secs = env_u64("VEHICLE_POS_INTERVAL_SECS", 15, 2);
    let default_alerts_secs = env_u64("SERVICE_ALERTS_INTERVAL_SECS", 300, 10);
    let maint_secs = env_u64("PARTITION_MAINT_INTERVAL_SECS", 3600, 60);
    let max_concurrent_per_host = env_u64("MAX_CONCURRENT_PER_HOST", 1, 1) as usize;
    let min_host_gap_ms = env_u64("MIN_HOST_GAP_MS", 250, 0);

    info!(
        default_tu_secs,
        default_vp_secs,
        default_alerts_secs,
        max_concurrent_per_host,
        min_host_gap_ms,
        "Loaded GTFS-RT ingestor rate configuration"
    );

    // 2. PostgreSQL connection pool
    let db_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:postgres@localhost:5432/gtfs".into());

    let mut pg_cfg = Config::new();
    pg_cfg.url = Some(db_url);
    let pool = pg_cfg
        .create_pool(Some(Runtime::Tokio1), NoTls)
        .context("creating PostgreSQL pool")?;

    // 3. Ensure daily partitions exist and prune expired data before starting workers
    run_maintenance(&pool).await?;

    // 4. Optional Tile38 live vehicle cache (enabled when TILE38_URL is set)
    let tile38 = connect_tile38().await?;

    // 5. Shared per-host rate-limited HTTP client, secret resolver, and static trip cache
    let raw_http = reqwest::Client::builder()
        .user_agent("gtfs-enthusiast-backend/0.1")
        .timeout(Duration::from_secs(20))
        .build()
        .context("building HTTP client")?;

    let http = RateLimitedHttp::new(
        raw_http,
        max_concurrent_per_host,
        Duration::from_millis(min_host_gap_ms),
    );

    let secrets = SecretResolver::from_env();
    let static_cache = StaticTripCache::new();

    // 6. Load all active realtime feeds from meta.feeds
    let feeds = load_active_rt_feeds(&pool).await?;
    if feeds.is_empty() {
        warn!("No active feeds with realtime URLs found in meta.feeds");
    }

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut handles = Vec::new();

    // 7. Background partition & alert retention maintenance
    {
        let pool = pool.clone();
        let mut rx = shutdown_rx.clone();
        let maint_interval = Duration::from_secs(maint_secs);
        handles.push(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(maint_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await; // Already executed at startup

            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        if let Err(e) = run_maintenance(&pool).await {
                            error!("Partition/retention maintenance failed: {e:#}");
                        }
                    }
                    _ = rx.changed() => {
                        info!("Stopping maintenance task");
                        break;
                    }
                }
            }
        }));
    }

    // 8. Spawn isolated per-feed workers, staggered per upstream host
    let mut tu_count = 0usize;
    let mut vp_count = 0usize;
    let mut alerts_count = 0usize;
    let mut host_slots: HashMap<String, u64> = HashMap::new();

    let mut next_host_stagger = |url: &str, interval_secs: u64| -> Duration {
        let slot = {
            let entry = host_slots.entry(host_key(url)).or_insert(0);
            let current = *entry;
            *entry += 1;
            current
        };
        let stagger_ms = (slot * 1000) % (interval_secs * 1000);
        Duration::from_millis(stagger_ms)
    };

    for feed in feeds {
        // --- TripUpdates worker ---
        if let Some(url) = feed.trip_updates_url {
            tu_count += 1;
            let interval_secs = feed
                .trip_updates_interval_secs
                .map(|s| s as u64)
                .unwrap_or(default_tu_secs)
                .max(5);
            let stagger = next_host_stagger(&url, interval_secs);

            let cfg = RtFeedConfig {
                feed_id: feed.feed_id,
                slug: feed.slug.clone(),
                timezone: feed.timezone,
                trip_updates_url: url,
                auth_headers: feed.auth.for_endpoint(FeedEndpoint::TripUpdates).clone(),
                trip_key_mode: feed.trip_key_mode,
            };

            let mut worker = TripUpdatesWorker::new(
                cfg.clone(),
                http.clone(),
                pool.clone(),
                secrets.clone(),
                static_cache.clone(),
            );
            let mut rx = shutdown_rx.clone();

            info!(
                feed = %cfg.slug,
                interval_secs,
                stagger_ms = stagger.as_millis() as u64,
                "Starting TripUpdates worker"
            );

            handles.push(tokio::spawn(async move {
                tokio::select! {
                    _ = tokio::time::sleep(stagger) => {}
                    _ = rx.changed() => return,
                }

                let mut ticker = tokio::time::interval(Duration::from_secs(interval_secs));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

                loop {
                    tokio::select! {
                        _ = ticker.tick() => {
                            if let Err(e) = worker.poll_once().await {
                                error!(feed = %cfg.slug, "TripUpdates poll failed: {e:#}");
                            }
                        }
                        _ = rx.changed() => {
                            info!(feed = %cfg.slug, "Stopping TripUpdates worker");
                            break;
                        }
                    }
                }
            }));
        }

        // --- VehiclePositions worker ---
        if let Some(url) = feed.vehicle_pos_url {
            vp_count += 1;
            let interval_secs = feed
                .vehicle_pos_interval_secs
                .map(|s| s as u64)
                .unwrap_or(default_vp_secs)
                .max(2);
            let stagger = next_host_stagger(&url, interval_secs);

            let cfg = VehicleFeedConfig {
                feed_id: feed.feed_id,
                slug: feed.slug.clone(),
                timezone: feed.timezone,
                vehicle_pos_url: url,
                auth_headers: feed
                    .auth
                    .for_endpoint(FeedEndpoint::VehiclePositions)
                    .clone(),
                trip_key_mode: feed.trip_key_mode,
            };

            let mut worker = VehiclePositionsWorker::new(
                cfg.clone(),
                http.clone(),
                pool.clone(),
                tile38.clone(),
                secrets.clone(),
                static_cache.clone(),
            );
            let mut rx = shutdown_rx.clone();

            info!(
                feed = %cfg.slug,
                interval_secs,
                stagger_ms = stagger.as_millis() as u64,
                "Starting VehiclePositions worker"
            );

            handles.push(tokio::spawn(async move {
                tokio::select! {
                    _ = tokio::time::sleep(stagger) => {}
                    _ = rx.changed() => return,
                }

                let mut ticker = tokio::time::interval(Duration::from_secs(interval_secs));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

                loop {
                    tokio::select! {
                        _ = ticker.tick() => {
                            if let Err(e) = worker.poll_once().await {
                                error!(feed = %cfg.slug, "VehiclePositions poll failed: {e:#}");
                            }
                        }
                        _ = rx.changed() => {
                            info!(feed = %cfg.slug, "Stopping VehiclePositions worker");
                            break;
                        }
                    }
                }
            }));
        }

        // --- ServiceAlerts worker ---
        if let Some(url) = feed.alerts_url {
            alerts_count += 1;
            let interval_secs = feed
                .alerts_interval_secs
                .map(|s| s as u64)
                .unwrap_or(default_alerts_secs)
                .max(10);
            let stagger = next_host_stagger(&url, interval_secs);

            let cfg = AlertFeedConfig {
                feed_id: feed.feed_id,
                slug: feed.slug.clone(),
                alerts_url: url,
                auth_headers: feed.auth.for_endpoint(FeedEndpoint::Alerts).clone(),
            };

            let mut worker = ServiceAlertsWorker::new(
                cfg.clone(),
                http.clone(),
                pool.clone(),
                secrets.clone(),
            );
            let mut rx = shutdown_rx.clone();

            info!(
                feed = %cfg.slug,
                interval_secs,
                stagger_ms = stagger.as_millis() as u64,
                "Starting ServiceAlerts worker"
            );

            handles.push(tokio::spawn(async move {
                tokio::select! {
                    _ = tokio::time::sleep(stagger) => {}
                    _ = rx.changed() => return,
                }

                let mut ticker = tokio::time::interval(Duration::from_secs(interval_secs));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

                loop {
                    tokio::select! {
                        _ = ticker.tick() => {
                            if let Err(e) = worker.poll_once().await {
                                error!(feed = %cfg.slug, "ServiceAlerts poll failed: {e:#}");
                            }
                        }
                        _ = rx.changed() => {
                            info!(feed = %cfg.slug, "Stopping ServiceAlerts worker");
                            break;
                        }
                    }
                }
            }));
        }
    }

    info!(
        trip_update_workers = tu_count,
        vehicle_pos_workers = vp_count,
        service_alert_workers = alerts_count,
        "GTFS-RT ingestor running"
    );

    // 9. Wait for SIGINT / SIGTERM and drain all workers cleanly
    shutdown_signal().await;
    info!("Shutdown signal received, stopping all workers...");
    let _ = shutdown_tx.send(true);

    for handle in handles {
        if let Err(e) = handle.await {
            error!("Worker task join error: {e}");
        }
    }

    info!("All workers stopped cleanly");
    Ok(())
}

async fn run_maintenance(pool: &Pool) -> Result<()> {
    partitions::maintain_date_partitions(pool).await?;
    partitions::maintain_timestamp_partitions(pool).await?;
    partitions::prune_expired_alerts(pool).await?;
    Ok(())
}

async fn connect_tile38() -> Result<Option<ConnectionManager>> {
    match std::env::var("TILE38_URL") {
        Ok(url) if !url.is_empty() => {
            let client = redis::Client::open(url.as_str()).context("invalid TILE38_URL")?;
            let mgr = ConnectionManager::new(client)
                .await
                .context("connecting to Tile38")?;
            info!("Connected to Tile38 live cache");
            Ok(Some(mgr))
        }
        _ => {
            info!("TILE38_URL not set; running without Tile38 live cache");
            Ok(None)
        }
    }
}

async fn load_active_rt_feeds(pool: &Pool) -> Result<Vec<ActiveFeed>> {
    let client = pool.get().await?;
    let rows = client
        .query(
            "SELECT feed_id, slug, timezone, trip_updates_url, vehicle_pos_url,
                    alerts_url, auth_headers, trip_key_mode,
                    trip_updates_interval_secs, vehicle_pos_interval_secs, alerts_interval_secs
             FROM meta.feeds
             WHERE is_active = TRUE
               AND (
                   trip_updates_url IS NOT NULL
                   OR vehicle_pos_url IS NOT NULL
                   OR alerts_url IS NOT NULL
               )
             ORDER BY feed_id",
            &[],
        )
        .await?;

    let mut feeds = Vec::with_capacity(rows.len());
    for r in rows {
        let slug: String = r.get(1);
        let tz_str: String = r.get(2);
        let timezone: Tz = tz_str
            .parse()
            .with_context(|| format!("invalid IANA timezone '{tz_str}' for feed '{slug}'"))?;
        let Json(auth): Json<FeedAuthConfig> = r.get(6);
        let trip_key_mode = TripKeyMode::from_db(r.get::<_, &str>(7));

        feeds.push(ActiveFeed {
            feed_id: r.get(0),
            slug,
            timezone,
            trip_updates_url: r.get(3),
            vehicle_pos_url: r.get(4),
            alerts_url: r.get(5),
            auth,
            trip_key_mode,
            trip_updates_interval_secs: r.get(8),
            vehicle_pos_interval_secs: r.get(9),
            alerts_interval_secs: r.get(10),
        });
    }
    Ok(feeds)
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(e) = signal::ctrl_c().await {
            error!("Failed to install Ctrl+C handler: {e}");
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match signal::unix::signal(signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(e) => {
                error!("Failed to install SIGTERM handler: {e}");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}