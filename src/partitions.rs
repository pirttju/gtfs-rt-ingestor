use anyhow::Result;
use chrono::{Duration, NaiveDate, Utc};
use deadpool_postgres::Pool;
use tracing::info;

const RETENTION_DAYS: i64 = 7;

const DATE_PARTITIONED_TABLES: &[&str] = &[
    "trip_executions",
    "stop_time_executions",
];

const TIMESTAMP_PARTITIONED_TABLES: &[&str] = &[
    "vehicle_positions",
];

/// Creates daily partitions for `[today - 1, today + 3]` and drops partitions older than 7 days.
pub async fn maintain_date_partitions(pool: &Pool) -> Result<()> {
    let client = pool.get().await?;
    let today = Utc::now().date_naive();

    // 1. Pre-create partitions: yesterday through 3 days ahead
    for offset in -1..=3 {
        let day = today + Duration::days(offset);
        let next_day = day + Duration::days(1);
        let suffix = day.format("%Y_%m_%d");

        for &table in DATE_PARTITIONED_TABLES {
            let sql = format!(
                "CREATE TABLE IF NOT EXISTS gtfs_history.{table}_{suffix}
                 PARTITION OF gtfs_history.{table}
                 FOR VALUES FROM ('{day}') TO ('{next_day}')"
            );
            client.execute(&sql, &[]).await?;
        }
    }

    // 2. Drop partitions strictly older than RETENTION_DAYS
    let cutoff = today - Duration::days(RETENTION_DAYS);

    for &table in DATE_PARTITIONED_TABLES {
        let prefix = format!("{table}_");
        let rows = client
            .query(
                "SELECT c.relname
                 FROM pg_inherits i
                 JOIN pg_class c ON c.oid = i.inhrelid
                 JOIN pg_class p ON p.oid = i.inhparent
                 JOIN pg_namespace n ON n.oid = p.relnamespace
                 WHERE n.nspname = 'gtfs_history' AND p.relname = $1",
                &[&table],
            )
            .await?;

        for row in rows {
            let relname: String = row.get(0);
            if let Some(date_str) = relname.strip_prefix(&prefix) {
                if let Ok(part_date) = NaiveDate::parse_from_str(date_str, "%Y_%m_%d") {
                    if part_date < cutoff {
                        info!(table = %relname, "Dropping expired partition (> {RETENTION_DAYS}d)");
                        client
                            .execute(&format!("DROP TABLE IF EXISTS gtfs_history.{relname}"), &[])
                            .await?;
                    }
                }
            }
        }
    }

    Ok(())
}

/// Call this inside `maintain_date_partitions` (or alongside it) for TIMESTAMPTZ-partitioned tables.
pub async fn maintain_timestamp_partitions(pool: &Pool) -> Result<()> {
    let client = pool.get().await?;
    let today = Utc::now().date_naive();

    // 1. Pre-create UTC-day partitions for [today - 1, today + 3]
    for offset in -1..=3 {
        let day = today + Duration::days(offset);
        let next_day = day + Duration::days(1);
        let suffix = day.format("%Y_%m_%d");

        for &table in TIMESTAMP_PARTITIONED_TABLES {
            let sql = format!(
                "CREATE TABLE IF NOT EXISTS gtfs_history.{table}_{suffix}
                 PARTITION OF gtfs_history.{table}
                 FOR VALUES FROM ('{day} 00:00:00+00') TO ('{next_day} 00:00:00+00')"
            );
            client.execute(&sql, &[]).await?;
        }
    }

    // 2. Drop partitions older than RETENTION_DAYS (7 days)
    let cutoff = today - Duration::days(RETENTION_DAYS);

    for &table in TIMESTAMP_PARTITIONED_TABLES {
        let prefix = format!("{table}_");
        let rows = client
            .query(
                "SELECT c.relname
                 FROM pg_inherits i
                 JOIN pg_class c ON c.oid = i.inhrelid
                 JOIN pg_class p ON p.oid = i.inhparent
                 JOIN pg_namespace n ON n.oid = p.relnamespace
                 WHERE n.nspname = 'gtfs_history' AND p.relname = $1",
                &[&table],
            )
            .await?;

        for row in rows {
            let relname: String = row.get(0);
            if let Some(date_str) = relname.strip_prefix(&prefix) {
                if let Ok(part_date) = NaiveDate::parse_from_str(date_str, "%Y_%m_%d") {
                    if part_date < cutoff {
                        info!(table = %relname, "Dropping expired partition (> {RETENTION_DAYS}d)");
                        client
                            .execute(&format!("DROP TABLE IF EXISTS gtfs_history.{relname}"), &[])
                            .await?;
                    }
                }
            }
        }
    }

    Ok(())
}

/// Deletes ended service alerts older than 7 days while preserving long-running active alerts.
pub async fn prune_expired_alerts(pool: &Pool) -> Result<()> {
    let client = pool.get().await?;
    let deleted = client
        .execute(
            "DELETE FROM gtfs_history.service_alerts
             WHERE is_active = FALSE
               AND last_seen_at < NOW() - ($1::bigint * INTERVAL '1 day')",
            &[&RETENTION_DAYS],
        )
        .await?;

    if deleted > 0 {
        info!(deleted, "Pruned expired service_alerts (> {RETENTION_DAYS}d)");
    }
    Ok(())
}