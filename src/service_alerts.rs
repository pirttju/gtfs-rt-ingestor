use crate::auth::{HeaderAuthConfig, SecretResolver};
use crate::gtfs_rt::{EntitySelector, FeedMessage, TimeRange, TranslatedString};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use deadpool_postgres::Pool;
use prost::Message;
use serde::Serialize;
use serde_json::Value;
use std::collections::HashMap;
use tracing::{debug, info};

#[derive(Debug, Clone)]
pub struct AlertFeedConfig {
    pub feed_id: i16,
    pub slug: String,
    pub alerts_url: String,
    pub auth_headers: HeaderAuthConfig,
}

#[derive(Serialize)]
struct ActivePeriodJson {
    #[serde(skip_serializing_if = "Option::is_none")]
    start: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    end: Option<u64>,
}

#[derive(Serialize)]
struct TripSelectorJson {
    #[serde(skip_serializing_if = "Option::is_none")]
    trip_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    route_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    direction_id: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    start_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    start_date: Option<String>,
}

#[derive(Serialize)]
struct InformedEntityJson {
    #[serde(skip_serializing_if = "Option::is_none")]
    agency_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    route_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    route_type: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    direction_id: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stop_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    trip: Option<TripSelectorJson>,
}

#[derive(Serialize)]
struct TranslationJson {
    text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    language: Option<String>,
}

struct AlertRow {
    alert_id: String,
    cause: Option<i16>,
    effect: Option<i16>,
    severity_level: Option<i16>,
    active_periods: Value,
    informed_entities: Value,
    header_text: Option<Value>,
    description_text: Option<Value>,
    url: Option<Value>,
}

pub struct ServiceAlertsWorker {
    feed: AlertFeedConfig,
    http: reqwest::Client,
    pool: Pool,
    secrets: SecretResolver,
    last_header_ts: Option<u64>,
}

impl ServiceAlertsWorker {
    pub fn new(
        feed: AlertFeedConfig,
        http: reqwest::Client,
        pool: Pool,
        secrets: SecretResolver,
    ) -> Self {
        Self {
            feed,
            http,
            pool,
            secrets,
            last_header_ts: None,
        }
    }

    /// Executes one 5-minute poll cycle: fetch -> decode -> transactional upsert + expire missing alerts.
    pub async fn poll_once(&mut self) -> Result<()> {
        let headers = self
            .secrets
            .resolve_headers(&self.feed.auth_headers)
            .await
            .with_context(|| format!("resolving auth headers for '{}'", self.feed.slug))?;

        let resp = self
            .http
            .get(&self.feed.alerts_url)
            .headers(headers)
            .send()
            .await
            .context("fetching ServiceAlerts feed")?
            .error_for_status()?;

        let bytes = resp.bytes().await.context("reading ServiceAlerts body")?;
        let feed_msg = FeedMessage::decode(bytes).context("decoding GTFS-RT alerts protobuf")?;

        if let Some(ts) = feed_msg.header.timestamp {
            if self.last_header_ts == Some(ts) {
                debug!(feed = %self.feed.slug, ts, "Alerts header timestamp unchanged, skipping");
                return Ok(());
            }
            self.last_header_ts = Some(ts);
        }

        let observed_at = feed_msg
            .header
            .timestamp
            .and_then(|ts| DateTime::from_timestamp(ts as i64, 0))
            .unwrap_or_else(Utc::now);

        // Deduplicate by alert_id in case an agency emits duplicate FeedEntity IDs
        let mut alert_map: HashMap<String, AlertRow> = HashMap::with_capacity(feed_msg.entity.len());

        for entity in &feed_msg.entity {
            if entity.is_deleted == Some(true) || entity.id.is_empty() {
                continue;
            }
            let Some(alert) = &entity.alert else { continue };

            #[allow(deprecated)]
            let active_periods = serde_json::to_value(convert_periods(&alert.active_period))?;
            let informed_entities = serde_json::to_value(convert_entities(&alert.informed_entity))?;
            let header_text = convert_translated(alert.header_text.as_ref())?;
            let description_text = convert_translated(alert.description_text.as_ref())?;
            let url = convert_translated(alert.url.as_ref())?;

            alert_map.insert(
                entity.id.clone(),
                AlertRow {
                    alert_id: entity.id.clone(),
                    cause: alert.cause.map(|c| c as i16),
                    effect: alert.effect.map(|e| e as i16),
                    severity_level: alert.severity_level.map(|s| s as i16),
                    active_periods,
                    informed_entities,
                    header_text,
                    description_text,
                    url,
                },
            );
        }

        let rows: Vec<AlertRow> = alert_map.into_values().collect();
        let (upserted, deactivated) = self.sync_alerts_tx(&rows, observed_at).await?;

        info!(
            feed = %self.feed.slug,
            active = upserted,
            deactivated,
            "Synced ServiceAlerts"
        );
        Ok(())
    }

    async fn sync_alerts_tx(
        &self,
        rows: &[AlertRow],
        observed_at: DateTime<Utc>,
    ) -> Result<(usize, u64)> {
        let mut client = self.pool.get().await?;
        let tx = client.transaction().await?;

        let active_ids: Vec<&str> = rows.iter().map(|r| r.alert_id.as_str()).collect();

        // 1. Upsert all currently present alerts
        if !rows.is_empty() {
            let n = rows.len();
            let feed_ids = vec![self.feed.feed_id; n];
            let seen_ats = vec![observed_at; n];

            let mut causes = Vec::with_capacity(n);
            let mut effects = Vec::with_capacity(n);
            let mut severities = Vec::with_capacity(n);
            let mut periods = Vec::with_capacity(n);
            let mut entities = Vec::with_capacity(n);
            let mut headers = Vec::with_capacity(n);
            let mut descriptions = Vec::with_capacity(n);
            let mut urls = Vec::with_capacity(n);

            for r in rows {
                causes.push(r.cause);
                effects.push(r.effect);
                severities.push(r.severity_level);
                periods.push(&r.active_periods);
                entities.push(&r.informed_entities);
                headers.push(r.header_text.as_ref());
                descriptions.push(r.description_text.as_ref());
                urls.push(r.url.as_ref());
            }

            tx.execute(
                "INSERT INTO gtfs_history.service_alerts (
                    feed_id, alert_id, is_active, first_seen_at, last_seen_at,
                    cause, effect, severity_level,
                    active_periods, informed_entities,
                    header_text, description_text, url
                 )
                 SELECT
                    u.feed_id, u.alert_id, TRUE, u.seen_at, u.seen_at,
                    u.cause, u.effect, u.severity_level,
                    u.active_periods, u.informed_entities,
                    u.header_text, u.description_text, u.url
                 FROM UNNEST(
                    $1::int2[], $2::text[], $3::timestamptz[],
                    $4::int2[], $5::int2[], $6::int2[],
                    $7::jsonb[], $8::jsonb[],
                    $9::jsonb[], $10::jsonb[], $11::jsonb[]
                 ) AS u(
                    feed_id, alert_id, seen_at,
                    cause, effect, severity_level,
                    active_periods, informed_entities,
                    header_text, description_text, url
                 )
                 ON CONFLICT (feed_id, alert_id) WHERE is_active = TRUE DO UPDATE SET
                    last_seen_at      = GREATEST(gtfs_history.service_alerts.last_seen_at, EXCLUDED.last_seen_at),
                    cause             = EXCLUDED.cause,
                    effect            = EXCLUDED.effect,
                    severity_level    = EXCLUDED.severity_level,
                    active_periods    = EXCLUDED.active_periods,
                    informed_entities = EXCLUDED.informed_entities,
                    header_text       = EXCLUDED.header_text,
                    description_text  = EXCLUDED.description_text,
                    url               = EXCLUDED.url",
                &[
                    &feed_ids,
                    &active_ids,
                    &seen_ats,
                    &causes,
                    &effects,
                    &severities,
                    &periods,
                    &entities,
                    &headers,
                    &descriptions,
                    &urls,
                ],
            )
            .await
            .context("upserting active service_alerts")?;
        }

        // 2. Mark previously active alerts no longer present in the feed as ended
        let deactivated = tx
            .execute(
                "UPDATE gtfs_history.service_alerts
                 SET is_active = FALSE,
                     ended_at = $2
                 WHERE feed_id = $1
                   AND is_active = TRUE
                   AND NOT (alert_id = ANY($3::text[]))",
                &[&self.feed.feed_id, &observed_at, &active_ids],
            )
            .await
            .context("deactivating ended service_alerts")?;

        tx.commit().await?;
        Ok((rows.len(), deactivated))
    }
}

// --- Protobuf -> JSONB Converters ---

fn convert_periods(periods: &[TimeRange]) -> Vec<ActivePeriodJson> {
    periods
        .iter()
        .map(|p| ActivePeriodJson {
            start: p.start,
            end: p.end,
        })
        .collect()
}

fn convert_entities(entities: &[EntitySelector]) -> Vec<InformedEntityJson> {
    entities
        .iter()
        .map(|e| InformedEntityJson {
            agency_id: e.agency_id.clone().filter(|s| !s.is_empty()),
            route_id: e.route_id.clone().filter(|s| !s.is_empty()),
            route_type: e.route_type,
            direction_id: e.direction_id,
            stop_id: e.stop_id.clone().filter(|s| !s.is_empty()),
            trip: e.trip.as_ref().map(|t| TripSelectorJson {
                trip_id: t.trip_id.clone().filter(|s| !s.is_empty()),
                route_id: t.route_id.clone().filter(|s| !s.is_empty()),
                direction_id: t.direction_id,
                start_time: t.start_time.clone().filter(|s| !s.is_empty()),
                start_date: t.start_date.clone().filter(|s| !s.is_empty()),
            }),
        })
        .collect()
}

fn convert_translated(ts: Option<&TranslatedString>) -> Result<Option<Value>> {
    let Some(ts) = ts else { return Ok(None) };
    if ts.translation.is_empty() {
        return Ok(None);
    }
    let items: Vec<TranslationJson> = ts
        .translation
        .iter()
        .map(|t| TranslationJson {
            text: t.text.clone(),
            language: t.language.clone().filter(|s| !s.is_empty()),
        })
        .collect();
    Ok(Some(serde_json::to_value(items)?))
}