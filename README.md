# gtfs-rt-ingestor

A lightweight Rust daemon that polls GTFS Realtime feeds:

- **`TripUpdates`** → PostgreSQL `gtfs_history.trip_executions` & `stop_time_executions`
- **`VehiclePositions`** → Optional **Tile38** live map cache + deduplicated PostgreSQL `gtfs_history.vehicle_positions`

## Prerequisites

- **Rust** 1.80+ and **`protoc`** (Protocol Buffers compiler, required by `prost-build`)
- **PostgreSQL 16+**
- **Tile38** _(optional, for live vehicle map caching)_
- **gtfs-static-importer** for GTFS static schedule

## Setup

### 1. Apply Realtime Database Migrations

```bash
psql "$DATABASE_URL" -f migrations/001_history_trip_executions.sql
psql "$DATABASE_URL" -f migrations/002_history_vehicle_positions.sql
```

### 2. Configure Realtime URLs in `meta.feeds`

For example, Nysse from Tampere:

```sql
UPDATE meta.feeds
SET trip_updates_url = 'https://data.waltti.fi/tampere/api/gtfsrealtime/v1.0/feed/tripupdate',
    vehicle_pos_url  = 'https://data.waltti.fi/tampere/api/gtfsrealtime/v1.0/feed/vehicleposition'
WHERE slug = 'tampere';
```

### 3. Start Tile38

```bash
docker run -d --name tile38 -p 9851:9851 tile38/tile38
```

## Run

```bash
cargo build --release

DATABASE_URL="postgres://postgres:postgres@localhost:5432/gtfs" \
TILE38_URL="redis://127.0.0.1:9851" \
RUST_LOG="gtfs_rt_ingestor=info" \
./target/release/gtfs-rt-ingestor
```

Press `Ctrl+C` (or send `SIGTERM`) to drain and stop all workers cleanly.

## Configuration

| Environment Variable | Default                                            | Description                                          |
| :------------------- | :------------------------------------------------- | :--------------------------------------------------- |
| `DATABASE_URL`       | `postgres://postgres:postgres@localhost:5432/gtfs` | PostgreSQL connection string                         |
| `TILE38_URL`         | _(disabled)_                                       | Optional Tile38 URL (e.g., `redis://127.0.0.1:9851`) |
| `RUST_LOG`           | `gtfs_rt_ingestor=info`                            | Log level filter                                     |
| `SECRETS_DIR`        | _(disabled)_                                       | Directory for `type: "file"` header secrets          |
| `SECRETS_ENV_PREFIX` | `GTFS_SECRET_`                                     | Prefix for `type: "env"` header secrets              |

## Authenticated Feeds (Custom Headers & Tokens)

Feeds requiring API keys or Bearer tokens are configured via secret indirection in the `meta.feeds.auth_headers` JSONB column. Raw tokens are never stored in PostgreSQL.

### Per-URL Scoping & Precedence

`auth_headers` is scoped by endpoint so static and realtime URLs can have independent credentials (or no credentials at all). Unknown keys are rejected at startup to prevent silent typos.

| Key                 | Applies To                                                                           |
| :------------------ | :----------------------------------------------------------------------------------- |
| `default`           | Fallback for any endpoint without a more specific section                            |
| `static`            | `static_url`                                                                         |
| `realtime`          | Shared fallback for all GTFS-RT URLs (`trip_updates`, `vehicle_positions`, `alerts`) |
| `trip_updates`      | `trip_updates_url`                                                                   |
| `vehicle_positions` | `vehicle_pos_url`                                                                    |
| `alerts`            | `alerts_url`                                                                         |

Resolution order (most specific wins):

- **Static:** `static` → `default`
- **TripUpdates:** `trip_updates` → `realtime` → `default`
- **VehiclePositions:** `vehicle_positions` → `realtime` → `default`
- **ServiceAlerts:** `alerts` → `realtime` → `default`

> Setting an endpoint to `{}` explicitly sends **no headers** (useful for opting one public URL out of `realtime` or `default`).

### Header Value Sources

| `type`  | Fields                        | Description                                                                                                              |
| :------ | :---------------------------- | :----------------------------------------------------------------------------------------------------------------------- |
| `env`   | `name`, `prefix` _(optional)_ | Reads env var `GTFS_SECRET_<name>` (`name` must match `[A-Z0-9_]+`).                                                     |
| `file`  | `name`, `prefix` _(optional)_ | Reads a plain filename inside `SECRETS_DIR` (e.g., `/run/secrets/<name>`). Trailing newlines are stripped automatically. |
| `plain` | `value`                       | Static non-secret header (e.g., `Accept-Language`). Do not store tokens here.                                            |

### Examples

For Nysse in Tampere, use Digitransit key for static feed + Waltti token for all realtime feeds:

```sql
UPDATE meta.feeds
SET auth_headers = '{
  "static": {
    "digitransit-subscription-key": { "type": "file", "name": "digitransit_key" }
  },
  "realtime": {
    "Authorization": { "type": "file", "name": "waltti_token", "prefix": "Basic " }
  }
}'::jsonb
WHERE slug = 'tampere';
```

Supplying secrets at runtime:

```bash
DATABASE_URL="postgres://postgres:postgres@localhost:5432/gtfs" \
SECRETS_DIR="/run/secrets" \
TILE38_URL="redis://127.0.0.1:9851" \
RUST_LOG="gtfs_rt_ingestor=info" \
./target/release/gtfs-rt-ingestor
```
