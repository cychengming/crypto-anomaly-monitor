# Crypto Anomaly Monitor

Real-time cryptocurrency market anomaly monitoring system built with Java 21, Apache Kafka (KRaft), Apache Flink 2.x, InfluxDB 2.x, and Grafana.

See [docs/design-report.md](docs/design-report.md) for the full architecture, state design, failure-handling analysis, and staged roadmap, [docs/stage5-benchmarks.md](docs/stage5-benchmarks.md) for Stage 5 multi-symbol & replay measurements, [docs/stage6-simulated-risk-design.md](docs/stage6-simulated-risk-design.md) for the optional Simulated Portfolio Risk extension, [docs/stage7-onnx-anomaly-design.md](docs/stage7-onnx-anomaly-design.md) for Stage 7 ONNX anomaly scoring, [docs/stage8-ml-risk-guard-design.md](docs/stage8-ml-risk-guard-design.md) for Stage 8 closed-loop ML risk guarding & alerting, and [docs/gke-migration-plan.md](docs/gke-migration-plan.md) for the Hybrid GKE deployment plan.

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
- `collector` — Binance Spot WebSocket/REST ingestion (`--mode=collect` streams `@aggTrade` into Kafka `agg-trades` with gap backfill, 24h rollover, feed-lag percentiles, and stale-feed telemetry; `--mode=check` verifies Stage 0 connectivity; `--mode=replay` replays recorded `agg-trades` slices into `agg-trades-replay` at `10x`/`50x`/`max` speed).
- `flink-job` — Apache Flink 2.3.1 stream-processing job (checkpointed Kafka `agg-trades` + compacted `rule-changes` -> 1m/10s sliding windows with `allowedLateness` -> minute-boundary `MapState` baselines & 5m/15m Redis Lua snapshots -> adaptive rules & broadcast hot-swaps + event-time suppression -> MySQL `alerts` upsert, InfluxDB `window_metrics` + `pipeline_health`).
- `rule-publisher` — Polls versioned rules from MySQL `rules` and publishes updates keyed by `rule_key` to compacted Kafka `rule-changes`.
- `risk-gateway` — Stage 6 **Simulated** Pre-Trade Risk HTTP gateway (`--mode=serve`, per-account locks, in-flight reservation, fail-closed Redis TTL gate, OMS reconciliation, Kafka `simulated-orders`/`simulated-fills`) and built-in simulated trader client (`--mode=simulate`).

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

- **Kafka**: `localhost:9092` (topics initialized automatically: `agg-trades` [6p], `rule-changes` [1p, compacted], `agg-trades-replay` [6p], `simulated-orders` [6p], `simulated-fills` [6p], `risk-commands` [1p])
- **InfluxDB 2.x**: `http://localhost:8086` (org `crypto-monitor`, buckets `window_metrics` [90d], `pipeline_health` [30d], and `portfolio_risk` [30d], default dev credentials `admin` / `adminpassword123`, token `crypto-monitor-dev-token`)
- **MySQL 8.4**: `localhost:3306` (database `crypto_monitor`, user `monitor` / `monitorpassword123`, initialized with `alerts`, `rules`, `risk_accounts`, `risk_events`, and `risk_audit_log` from [01-schema.sql](infra/mysql/init/01-schema.sql))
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

## Stage 1–5 End-to-End Pipeline

After building (`mvn -B -DskipTests package`) and starting Docker Compose (`docker compose up -d`), run the collector, rule-publisher, and Flink job in separate terminals:

1. **Collector** (streams live `BTCUSDT` and `ETHUSDT` `@aggTrade` events into Kafka `agg-trades`, buffers & backfills short disconnects via REST, and reports gaps/rollovers/stale feeds to `pipeline_health`):

```bash
mvn -pl collector exec:java "-Dexec.args=--symbols=BTCUSDT,ETHUSDT --kafka-bootstrap=localhost:9092"
```

2. **Rule Publisher** (polls MySQL `rules` every 2s and publishes versioned rule snapshots to compacted Kafka `rule-changes`; pass `--run-once` for a one-shot sync):

```bash
java -jar rule-publisher/target/rule-publisher-0.1.0-SNAPSHOT.jar \
  --kafka-bootstrap=localhost:9092 \
  --poll-interval-ms=2000
```

3. **Flink job** (computes 1m/10s sliding windows with incremental checkpoints and `allowedLateness`, maintains non-overlapping minute-boundary `MapState` baselines and 5m/15m Redis Lua snapshots, evaluates `FIXED_PRICE_MOVE_1M`, `VOLUME_SURGE_1M`, `RETURN_ZSCORE_1M`, `VWAP_DEVIATION_1M` with combined `WARN -> CRITICAL` escalation, hot-swaps rules via `rule-changes` broadcast state with `open()` MySQL cold-start fallback, and writes idempotently to InfluxDB, Redis, and MySQL):

```bash
java -jar flink-job/target/flink-job-0.1.0-SNAPSHOT.jar \
  --kafka-bootstrap=localhost:9092 \
  --starting-offsets=committed-latest \
  --checkpoint-interval-ms=10000 \
  --out-of-orderness-seconds=5 \
  --allowed-lateness-seconds=5 \
  --idleness-seconds=15 \
  --alert-cooldown-ms=60000 \
  --redis-ttl-seconds=120
```

- `--starting-offsets` supports `committed-latest` (default, resumes committed offsets on restart), `committed-earliest`, `latest`, and `earliest`.
- `--pinned-rule-version=<version>` pins evaluation to the initial rule snapshot and ignores live `rule-changes` broadcasts for deterministic replays; `--dynamic-rules-enabled=false` runs static rules without subscribing to `rule-changes`.
- `--baseline-warmup-minutes` (default `5`), `--baseline-history-minutes` (default `60`), `--volume-surge-multiplier` (`3.0`), `--return-zscore-threshold` (`3.0`), and `--vwap-deviation-threshold` (`0.003`) configure Stage 4 adaptive thresholds and fallback defaults.
- `--checkpoint-dir` defaults to `./checkpoints` (git-ignored).
- Pass `--influx-enabled=false`, `--mysql-enabled=false`, or `--redis-enabled=false` to disable external sinks in isolated local or replay benchmark runs.
- Redis `market:latest:<symbol>` writes use pipelined Jedis `EVALSHA` batching with per-symbol coalescing (`--redis-batch-size=50`, `--redis-flush-ms=1000`) and store `latest_price`, `price_change_1m`, `volume_1m`, `vwap_1m`, `trade_count_1m`, `event_time`, plus `price_change_5m`, `price_change_15m`, and `volume_baseline_mean` once minute-boundary baselines warm up.
- Pass `--webhook-url=<http-endpoint>` (`--webhook-rate-limit-per-minute=20`, `--webhook-timeout-ms=3000`) to enable rate-limited outbound webhook notifications (same-`windowEnd` late updates with `shouldNotify=false` are automatically skipped).
- To test dynamic rule hot-swaps live without restarting Flink, update `*:FIXED_PRICE_MOVE_1M` in MySQL (`UPDATE rules SET threshold_value = 0.00001, rule_version = rule_version + 1 WHERE rule_key = '*:FIXED_PRICE_MOVE_1M';`) while `rule-publisher` is running, then open **Crypto Anomaly Monitor - Overview** in Grafana at `http://localhost:3000`.

## Stage 5 Accelerated Replay & Benchmarks

Replay a recorded `agg-trades` slice into `agg-trades-replay` at `10x`, `50x`, or `max` speed while preserving event-time timestamps and ordering:

```bash
java -jar collector/target/collector-0.1.0-SNAPSHOT.jar \
  --mode=replay \
  --kafka-bootstrap=localhost:9092 \
  --source-topic=agg-trades \
  --target-topic=agg-trades-replay \
  --speed=max
```

Then run `flink-job` against the replay topic with pinned rules for deterministic latency/skew benchmarking:

```bash
java -jar flink-job/target/flink-job-0.1.0-SNAPSHOT.jar \
  --kafka-bootstrap=localhost:9092 \
  --kafka-topic=agg-trades-replay \
  --kafka-group-id=crypto-anomaly-monitor-replay \
  --starting-offsets=earliest \
  --pinned-rule-version=1 \
  --parallelism=2 \
  --influx-enabled=false \
  --mysql-enabled=false
```

See [docs/stage5-benchmarks.md](docs/stage5-benchmarks.md) for measured 20-symbol live soak and 1.45M-record replay results.

## Stage 6 Simulated Pre-Trade & Post-Trade Portfolio Risk

All accounts, cash, orders, and fills in Stage 6 are **simulated** (marked to real live Binance prices). Alongside `collector` and `flink-job`, start the Loop 2 Flink job, Loop 1 HTTP gateway, and optional simulated trader client:

```bash
# 1. Loop 2 Streaming Portfolio Risk (Flink)
java -cp flink-job/target/flink-job-0.1.0-SNAPSHOT.jar com.crypto.monitor.flink.risk.PortfolioRiskJob \
  --kafka-bootstrap=localhost:9092 --starting-offsets=latest

# 2. Loop 1 Pre-Trade Risk Gateway (HTTP :8088, Active-Active Redis Lua HA + Kafka risk-audit by default)
java -jar risk-gateway/target/risk-gateway-0.1.0-SNAPSHOT.jar \
  --mode=serve --port=8088 --kafka-bootstrap=localhost:9092 \
  --ha-state-store=redis --audit-store=kafka --http-threads=32

# 3. Optional Built-in Simulated Trader Traffic (--mode=simulate)
java -jar risk-gateway/target/risk-gateway-0.1.0-SNAPSHOT.jar \
  --mode=simulate --gateway-url=http://localhost:8088 --sim-interval-ms=2000
```

- **HTTP Endpoints**: `POST /api/v1/orders`, `POST /api/v1/orders/{id}/fill`, `POST /api/v1/orders/{id}/cancel`, `GET /api/v1/risk/accounts/{id}`, `POST /api/v1/risk/accounts/{id}/reset`, `GET /api/v1/market/latest/{symbol}`.
- **HA Hardening**: `risk-gateway` defaults to `--ha-state-store=redis` (atomic Redis Lua check-and-reserve) and `--audit-store=kafka` (async batched `risk-audit` Kafka stream persisted idempotently to MySQL by Flink `PortfolioRiskJob`, while critical `simulated-fills` and `risk-commands` use fail-loud sync `acks=all`), and Flink deduplicates `aggTradeId` per symbol for Active-Active `collector` pods. Pass `--ha-state-store=memory` or `--audit-store=mysql-async` for standalone mode. See [docs/stage6-simulated-risk-design.md](docs/stage6-simulated-risk-design.md) and [docs/ha-architecture.md](docs/ha-architecture.md).
- **Grafana**: Open **Simulated Portfolio Risk - Overview** at `http://localhost:3000` (`acct-steady`, `acct-noisy`, `acct-aggressive`).

## Stage 7 Real-Time Multivariate Market Anomaly Scoring (ONNX)

`CryptoAnomalyMonitorJob` embeds Microsoft ONNX Runtime (`com.microsoft.onnxruntime:onnxruntime`) to score a global 7-feature Isolation Forest model (`models/market-anomaly-iforest-v1.onnx` + `.json`) alongside Stage 4 deterministic rules.

```bash
# Train / re-export the global Isolation Forest ONNX artifact via uv (or pass --source=synthetic offline)
uv run --project ml python ml/train_isolation_forest.py --source=binance --days=3 --output-dir=models

# Run Flink with an external ONNX model override (or omit --onnx-model-path to use bundled classpath default)
java -jar flink-job/target/flink-job-0.1.0-SNAPSHOT.jar \
  --kafka-bootstrap=localhost:9092 \
  --onnx-enabled=true \
  --onnx-model-path=models/market-anomaly-iforest-v1.onnx
```

- **CLI Flags & Env**: `--onnx-enabled` (`ONNX_ENABLED=true`), `--onnx-model-path` (`ONNX_MODEL_PATH=""`), `--onnx-warn-threshold` (`ONNX_WARN_THRESHOLD`), and `--onnx-critical-threshold` (`ONNX_CRITICAL_THRESHOLD`).
- **Outputs**: Continuous `ml_anomaly_scores` points (`anomaly_score`, `inference_latency_us`) in InfluxDB -> **Crypto Anomaly Monitor - Overview** Grafana panels, `ml_anomaly_score` / `ml_model_version` fields in Redis `market:latest:<symbol>`, and `ML_ISOLATION_FOREST` `WARN`/`CRITICAL` alerts routed through `AlertSuppressionProcessFunction` to MySQL & Webhook. See [docs/stage7-onnx-anomaly-design.md](docs/stage7-onnx-anomaly-design.md).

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

## PR Merge Bot & Quality Gates

Changes target `main` via Pull Requests following [AGENTS.md](AGENTS.md) and the 11-gate policy in [docs/pr-merge-bot-policy.md](docs/pr-merge-bot-policy.md):

- **Automated Checks:** `CI / build-and-test`, `SonarCloud Code Analysis`, `PR Test Integrity Audit`, and `AI Code Review` run on every PR.
- **Risk-Tiered Approval:** Standard PRs within diff-size limits are automatically approved and squash-merged by the GitHub App once all gates pass; high-risk paths (`.github/workflows/**`, `infra/k8s/**`, `infra/mysql/**`, `Dockerfile*`, `pom.xml`, `AGENTS.md`, `models/**`, risk-core Java files) require explicit human review.
