use anyhow::{Context, Result};
use prost::bytes::Bytes;
use reqwest::header::{HeaderMap, RETRY_AFTER};
use reqwest::StatusCode;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Mutex as AsyncMutex, Semaphore};
use tokio::time::Instant;
use tracing::{debug, warn};

struct HostGate {
    /// Limits simultaneous in-flight HTTP requests to a single upstream host.
    semaphore: Semaphore,
    /// Earliest instant the next request to this host is allowed to start.
    next_allowed: AsyncMutex<Instant>,
}

/// Shared HTTP client wrapper that serializes/spaces requests per upstream host.
#[derive(Clone)]
pub struct RateLimitedHttp {
    client: reqwest::Client,
    gates: Arc<Mutex<HashMap<String, Arc<HostGate>>>>,
    max_concurrent_per_host: usize,
    min_host_gap: Duration,
}

impl RateLimitedHttp {
    pub fn new(
        client: reqwest::Client,
        max_concurrent_per_host: usize,
        min_host_gap: Duration,
    ) -> Self {
        Self {
            client,
            gates: Arc::new(Mutex::new(HashMap::new())),
            max_concurrent_per_host: max_concurrent_per_host.max(1),
            min_host_gap,
        }
    }

    fn gate_for_host(&self, host: &str) -> Arc<HostGate> {
        let mut map = self.gates.lock().expect("host gate map lock poisoned");
        map.entry(host.to_string())
            .or_insert_with(|| {
                Arc::new(HostGate {
                    semaphore: Semaphore::new(self.max_concurrent_per_host),
                    next_allowed: AsyncMutex::new(Instant::now()),
                })
            })
            .clone()
    }

    /// Performs an HTTP GET respecting per-host concurrency limits, minimum inter-request gap,
    /// and HTTP 429 `Retry-After` backoffs. Releases the host slot immediately after reading body bytes.
    pub async fn get_bytes(&self, url: &str, headers: HeaderMap) -> Result<Bytes> {
        let host = host_key(url);
        let gate = self.gate_for_host(&host);

        // 1. Acquire a concurrency permit for this host (prevents N simultaneous hits)
        let _permit = gate
            .semaphore
            .acquire()
            .await
            .context("host rate limiter semaphore closed")?;

        // 2. Respect minimum quiet gap / any active 429 backoff for this host
        {
            let next_allowed = gate.next_allowed.lock().await;
            let now = Instant::now();
            if *next_allowed > now {
                let wait = *next_allowed - now;
                debug!(host = %host, wait_ms = wait.as_millis() as u64, "Spacing request to shared host");
                tokio::time::sleep(wait).await;
            }
        }

        // 3. Execute the HTTP request and download the body
        let resp = self
            .client
            .get(url)
            .headers(headers)
            .send()
            .await
            .with_context(|| format!("HTTP GET failed for host '{host}'"))?;

        if resp.status() == StatusCode::TOO_MANY_REQUESTS {
            let retry_secs = resp
                .headers()
                .get(RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(15)
                .clamp(1, 120);

            let mut next_allowed = gate.next_allowed.lock().await;
            let backoff_until = Instant::now() + Duration::from_secs(retry_secs);
            if backoff_until > *next_allowed {
                *next_allowed = backoff_until;
            }
            warn!(
                host = %host,
                retry_secs,
                "Upstream returned HTTP 429; pausing requests to this host"
            );
            resp.error_for_status()?;
        }

        let resp = resp.error_for_status()?;
        let bytes = resp.bytes().await.context("reading HTTP response body")?;

        // 4. Record quiet gap after completion before releasing `_permit`
        if !self.min_host_gap.is_zero() {
            let mut next_allowed = gate.next_allowed.lock().await;
            let target = Instant::now() + self.min_host_gap;
            if target > *next_allowed {
                *next_allowed = target;
            }
        }

        Ok(bytes)
    }
}

pub fn host_key(url: &str) -> String {
    match reqwest::Url::parse(url) {
        Ok(parsed) => {
            let host = parsed.host_str().unwrap_or("unknown").to_ascii_lowercase();
            match parsed.port() {
                Some(p) => format!("{host}:{p}"),
                None => host,
            }
        }
        Err(_) => "unknown".to_string(),
    }
}