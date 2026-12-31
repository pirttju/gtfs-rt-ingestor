use crate::gtfs_rt::TripDescriptor;
use crate::trip_updates::{infer_service_date, parse_hhmmss_opt};
use chrono::{DateTime, NaiveDate, Utc};
use chrono_tz::Tz;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TripKeyMode {
    TripId,
    Composite,
}

impl TripKeyMode {
    pub fn from_db(s: &str) -> Self {
        if s == "composite" {
            Self::Composite
        } else {
            Self::TripId
        }
    }
}

/// Composite identifier for feeds where `trip_id` is absent or unstable across static reloads.
#[derive(Debug, Clone, Hash, PartialEq, Eq)]
pub struct CompositeLookup {
    pub service_date: NaiveDate,
    pub route_id: String,
    pub direction_id: i16, // -1 when omitted
    pub start_time_sec: i32,
}

impl CompositeLookup {
    /// Deterministic key stored in `gtfs_history.*.trip_id` (paired with `service_date` in the PK).
    pub fn canonical_id(&self) -> String {
        format!("{}:{}:{}", self.route_id, self.direction_id, self.start_time_sec)
    }

    /// Extracts a `CompositeLookup` from a GTFS-RT `TripDescriptor`.
    pub fn from_descriptor(
        td: &TripDescriptor,
        now_utc: DateTime<Utc>,
        tz: Tz,
    ) -> Option<Self> {
        let route_id = td.route_id.as_deref().filter(|s| !s.is_empty())?.to_string();
        let start_time_sec = td.start_time.as_deref().and_then(parse_hhmmss_opt)?;
        let direction_id = td.direction_id.map(|d| d as i16).unwrap_or(-1);
        let service_date = infer_service_date(
            td.start_date.as_deref(),
            Some(start_time_sec),
            now_utc,
            tz,
        );

        Some(Self {
            service_date,
            route_id,
            direction_id,
            start_time_sec,
        })
    }
}