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

Feeds requiring API keys or Bearer tokens are configured using secret indirection via the `meta.feeds.auth_headers` JSONB column. Raw tokens are never stored in PostgreSQL.

### Supported Header Sources

| `type`  | Fields                        | Description                                                                                                               |
| :------ | :---------------------------- | :------------------------------------------------------------------------------------------------------------------------ |
| `env`   | `name`, `prefix` _(optional)_ | Reads from env var `GTFS_SECRET_<name>` (`name` must match `[A-Z0-9_]+`).                                                 |
| `file`  | `name`, `prefix` _(optional)_ | Reads a single filename inside `SECRETS_DIR` (e.g., `/run/secrets/<name>`). Trailing newlines are stripped automatically. |
| `plain` | `value`                       | Static non-secret header (e.g., `Accept-Language`). Do not store tokens here.                                             |

### Configuration Example

1. Register the header mapping in PostgreSQL:

   ```sql
   UPDATE meta.feeds
   SET auth_headers = '{
     "Authorization": { "type": "file", "name": "waltti_token", "prefix": "Basic " }
   }'::jsonb
   WHERE slug = 'tampere';
   ```

2. Supply the secrets via environment variables and/or mounted secret files at runtime:

```bash
DATABASE_URL="postgres://postgres:postgres@localhost:5432/gtfs" \
SECRETS_DIR="/run/secrets" \
TILE38_URL="redis://127.0.0.1:9851" \
RUST_LOG="gtfs_rt_ingestor=info" \
./target/release/gtfs-rt-ingestor
```
