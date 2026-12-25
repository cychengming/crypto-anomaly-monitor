# Crypto Anomaly Monitor

Real-time cryptocurrency market anomaly monitoring system built with Java 21, Apache Kafka (KRaft), Apache Flink 2.x, InfluxDB 2.x, and Grafana.

See [docs/design-report.md](docs/design-report.md) for the full architecture, state design, failure-handling analysis, and staged roadmap, and [docs/gke-migration-plan.md](docs/gke-migration-plan.md) for the Hybrid GKE deployment plan.

## Pinned Toolchain & Services (Stage 0)

| Component | Version |
| --- | --- |
| Java | 21 (LTS) |
| Apache Flink | 2.3.1 |
| Flink Kafka Connector | 5.1.0-2.3 |
| Apache Kafka (KRaft) | 4.1.2 (`kafka-clients` 4.2.0) |
| InfluxDB | 2.7.12 |
| MySQL | 8.4.13 (`mysql-connector-j` 9.1.0) |
| Redis | 7.4.12-alpine (`jedis` 5.2.0) |
| Grafana | 12.4.10 |

## Modules

- `common` — Shared Flink POJOs (`AggTradeEvent`, `WindowMetric`, `ThresholdAlert`, `PipelineHealthEvent`) and Kafka topic constants (`KafkaTopics`).
- `collector` — Binance Spot WebSocket/REST ingestion (`--mode=collect` streams `@aggTrade` into Kafka `agg-trades` with gap backfill, 24h rollover, and stale-feed telemetry; `--mode=check` verifies Stage 0 connectivity).
- `flink-job` — Apache Flink 2.3.1 stream-processing job (checkpointed Kafka `agg-trades` -> 1m/10s sliding windows with `allowedLateness` -> InfluxDB `window_metrics` + Redis atomic Lua snapshots, dropped late-event side output -> InfluxDB `pipeline_health`, event-time alert suppression -> MySQL `alerts` upsert).
- `rule-publisher` — MySQL-to-Kafka rule sync service (placeholder; implemented in Stage 4).

## Build & Run Unit Tests

Ensure Java 21 is active on `PATH`:

```bash
mvn -B test
mvn -B -DskipTests install
```

To package the `flink-job` shaded jar for cluster submission (`flink-streaming-java` / `flink-clients` marked `provided`):

```bash
mvn -B -Pcluster package
```

## Local Infrastructure (Docker Compose)

Copy `.env.example` to `.env` if you want to override local defaults, then start Kafka (KRaft), InfluxDB 2.x, and Grafana:

```bash
docker compose up -d
```

Services started by default:

- **Kafka**: `localhost:9092` (topics initialized automatically: `agg-trades` [6 partitions, 7d retention], `rule-changes` [1 partition, compacted], `agg-trades-replay` [6 partitions, 7d retention])
- **InfluxDB 2.x**: `http://localhost:8086` (org `crypto-monitor`, buckets `window_metrics` [90d] and `pipeline_health` [30d], default dev credentials `admin` / `adminpassword123`, token `crypto-monitor-dev-token`)
- **MySQL 8.4**: `localhost:3306` (database `crypto_monitor`, user `monitor` / `monitorpassword123`, initialized with `alerts` and `rules` tables from [01-schema.sql](infra/mysql/init/01-schema.sql))
- **Redis 7.4**: `localhost:6379` (stores `market:latest:<symbol>` hashes with atomic Lua event-time guard + TTL)
- **Grafana**: `http://localhost:3000` (default dev credentials `admin` / `adminpassword123`, pre-provisioned InfluxDB + MySQL datasources and **Crypto Anomaly Monitor - Overview** dashboard including the Recent Alerts table)

Optional Flink 2.3.1 cluster profile (for cluster submission):

```bash
docker compose --profile flink up -d
```

Stop all containers:

```bash
docker compose down
```

## Stage 1–3 End-to-End Pipeline

After building (`mvn -B -DskipTests package`) and starting Docker Compose (`docker compose up -d`), run the collector and Flink job in two terminals:

1. **Collector** (streams live `BTCUSDT` and `ETHUSDT` `@aggTrade` events into Kafka `agg-trades`, buffers & backfills short disconnects via REST, and reports gaps/rollovers/stale feeds to `pipeline_health`):

```bash
mvn -pl collector exec:java "-Dexec.args=--symbols=BTCUSDT,ETHUSDT --kafka-bootstrap=localhost:9092"
```

2. **Flink job** (computes 1m/10s sliding windows with incremental checkpoints, `allowedLateness`, late-event side output to `pipeline_health`, Redis atomic Lua latest snapshots, event-time repeat suppression, and MySQL `alerts` upserts; runs the shaded jar directly so Flink's async operator deserialization uses the standard application classloader):

```bash
java -jar flink-job/target/flink-job-0.1.0-SNAPSHOT.jar \
  --kafka-bootstrap=localhost:9092 \
  --starting-offsets=committed-latest \
  --checkpoint-interval-ms=10000 \
  --out-of-orderness-seconds=5 \
  --allowed-lateness-seconds=5 \
  --idleness-seconds=15 \
  --price-change-threshold=0.005 \
  --alert-cooldown-ms=60000 \
  --redis-ttl-seconds=120
```

- `--starting-offsets` supports `committed-latest` (default, resumes committed offsets on restart), `committed-earliest`, `latest`, and `earliest`.
- `--checkpoint-dir` defaults to `./checkpoints` (git-ignored).
- Pass `--mysql-enabled=false` or `--redis-enabled=false` to disable external sinks in isolated local runs.
- To verify threshold alerts immediately on live market ticks, lower `--price-change-threshold=0.00001`. Then open **Crypto Anomaly Monitor - Overview** in Grafana at `http://localhost:3000`.

## Container Images (Docker / GKE)

Build both production images from the repository root:

```bash
docker build -f collector/Dockerfile -t crypto-monitor-collector:local .
docker build -f flink-job/Dockerfile -t crypto-monitor-flink-job:local .
```

- **Collector container** (run against the Docker Compose Kafka network):

```bash
docker run --rm --network crypto-anomaly-monitor_default crypto-monitor-collector:local \
  --symbols=BTCUSDT,ETHUSDT --kafka-bootstrap=kafka:29092
```

- **Flink Application Mode image** ([flink-job/Dockerfile](flink-job/Dockerfile)): builds `flink-job` with `-Pcluster`, places `/opt/flink/usrlib/flink-job.jar` for `local:///opt/flink/usrlib/flink-job.jar` (`FlinkDeployment` / GKE), and enables Flink's GCS filesystem plugin under `/opt/flink/plugins/gs-fs-hadoop/`.

## Stage 0 Binance Connectivity Check

Verify live Binance Spot REST (`/api/v3/aggTrades`) and WebSocket (`@aggTrade`) connectivity (automatically falls back from `stream.binance.com` / `api.binance.com` to `data-stream.binance.vision` / `data-api.binance.vision` if needed):

```bash
mvn -pl collector exec:java "-Dexec.args=--mode=check --symbol=BTCUSDT --max-messages=5 --timeout-seconds=20"
```

If an HTTP proxy is required in your network environment, pass `--proxy=http://127.0.0.1:7890` or set `BINANCE_PROXY_URI`.
