# Real-Time Cryptocurrency Anomaly Monitoring with Java and Flink

Revised personal project design report, calibrated for a **mid-level / strong new-grad Java Backend or Data Engineer** bar (3–5 weeks spare-time budget) so every design choice holds up under deep technical questioning.

---

## 1. Positioning

This project is a **real-time market anomaly monitoring system**. It ingests public aggregate trade streams from Binance, computes event-time windowed metrics and rolling features in Apache Flink, and raises alerts when price or volume moves abnormally.

It is **not** a trading risk-control system. A trading risk system approves or rejects orders based on account state—balances, positions, margin, and exposure limits. This project tracks none of those. Calling it "risk control" invites questions about pre-trade checks and margin calls that the system does not perform. Only the optional simulated-account extension in Section 11 would justify using the word "risk," and even then explicitly labeled as simulated.

The goal is an end-to-end Java stream-processing system built on free real-time data, where every component choice, state boundary, failure mode, and latency number can be explained and verified with tests and measurements.

---

## 2. What the First Milestone Does

1. Collect `BTCUSDT` and `ETHUSDT` public aggregate trades (`@aggTrade`) and publish them to a single-node KRaft Kafka broker.
2. Compute a 1-minute sliding window (10-second slide) of price change, volume, and VWAP in Flink by event time.
3. Emit a threshold alert when a metric crosses a limit.
4. Write `window_metrics` to InfluxDB 2.x and display them in Grafana.

Including single-node KRaft Kafka in Stage 1 (~15 lines of Docker Compose, no ZooKeeper) avoids writing a throwaway Flink WebSocket source that would be discarded in Stage 2. Redis, MySQL, dynamic broadcast rules, baseline statistics, and notifications are layered on once this core loop works. Two symbols prove the loop; Stage 5's multi-symbol soak and accelerated replay justify the architecture with measurements.

---

## 3. Technology Stack

| Layer | Choice | Role |
| --- | --- | --- |
| Market data | Binance Spot public WebSocket (`@aggTrade`) & public REST (`/api/v3/aggTrades`) | Free real-time feed and gap backfill; no API key required |
| Collector | Java WebSocket + HTTP client (`collector`) | Connect, answer pings, handle 24h rollover, detect gaps, buffer-and-backfill short disconnects, normalize |
| Buffer & replay | Apache Kafka (KRaft mode) | Decouple collection from processing; 7-day ordered raw-event log for replay and load testing; compacted rule-change topic |
| Stream processing | Apache Flink, Java API (`flink-job`) | Event-time sliding windows, non-overlapping baseline state, broadcast rules, checkpoints, late-event side output |
| Rule sync | Lightweight Java poller (`rule-publisher`) | Polls versioned MySQL rules and publishes snapshots to compacted Kafka `rule-changes` topic |
| Time series | InfluxDB 2.x | Aggregated `window_metrics` and `pipeline_health` only (no raw trades) |
| Latest state | Redis | Latest price, 1m/5m/15m price change, and volume baseline per symbol via atomic Lua updates with TTL |
| Alerts & rules | MySQL | Alert history (idempotent upsert) and versioned rule configuration |
| Dashboard | Grafana | Market panels from InfluxDB; alert table from MySQL |
| Local runtime | Docker Compose | KRaft Kafka, InfluxDB 2.x, Redis, MySQL, Grafana, and Flink |

Toolchain baseline: **Maven + Java 21 (LTS) + Apache Flink 2.x** (matching official `flink:...-java21` Docker images; JDK 25 is avoided until Flink completes full compatibility under `FLINK-37719`). Pin exact patch versions at Stage 0 startup and verify `flink-connector-kafka` matches the chosen Flink minor version.

---

## 4. Architecture and Component Boundaries

```mermaid
flowchart LR
    WS["Binance WS (@aggTrade)"] --> COL["Java Collector"]
    REST["Binance REST (/api/v3/aggTrades)"] -. "Short-gap backfill" .-> COL
    COL --> K_TRADES["Kafka: agg-trades (7d retention)"]
    COL --> INFLUX["InfluxDB 2.x (window_metrics, pipeline_health)"]

    MYSQL_RULES["MySQL: rules (versioned)"] --> PUB["Rule Polling Publisher"]
    PUB --> K_RULES["Kafka: rule-changes (compacted)"]
    MYSQL_RULES -. "Cold-start open() fallback" .-> FLINK

    K_TRADES --> FLINK["Flink Job"]
    K_RULES --> FLINK

    FLINK --> INFLUX
    FLINK --> REDIS["Redis (Lua conditional + TTL)"]
    FLINK --> MYSQL_ALERTS["MySQL: alerts (upsert)"]
    FLINK --> LATE["Late-Event Side Output"]
    LATE --> INFLUX

    INFLUX --> GRAFANA["Grafana"]
    MYSQL_ALERTS --> GRAFANA
```

### 4.1 The Over-Engineering Question

Two symbols generate a modest event rate that a single Java process could aggregate in memory. Kafka and Flink are included for properties a single in-memory process does not provide cleanly:

- A durable, symbol-ordered log that survives Flink restarts and enables repeatable offline replay for rule tuning and stress testing.
- Event-time windows with bounded out-of-orderness watermarks, partition idleness handling, keyed state, and consistent checkpoint recovery.

Those properties only become visible under higher load. Until Stage 5's multi-symbol soak (20–30 pairs) and accelerated replay benchmarks produce real numbers, the system should be described as *"designed to scale past two symbols,"* never *"proven at market-wide scale."*

### 4.2 Collector

The collector strictly ingests, normalizes, and monitors feed continuity. It performs no anomaly detection.

- **Stream choice (`@aggTrade`)**: Subscribe to `<symbol>@aggTrade` rather than raw `@trade`. Both `GET /api/v3/historicalTrades` and `GET /api/v3/aggTrades` are public on Binance Spot (security type `NONE`, no API key required), so `@aggTrade` is a deliberate engineering choice: a single market sweep across many resting orders emits one aggregate trade instead of dozens of micro-fills, cutting noise and backfill volume, while `/api/v3/aggTrades` has lower IP rate-limit weight and supports both `fromId` and `startTime`/`endTime`. Confirm exact field names against Binance Spot docs before coding.
- **Normalization**: Map each message into a standard POJO containing `symbol`, `aggTradeId`, `price` (`BigDecimal`), `quantity` (`BigDecimal`), `tradeTime` (exchange event time, ms), `buyerIsMaker`, `backfilled`, and `collectorReceiveTime` (local ingest time, ms).
- **WebSocket lifecycle**:
  - Respond to exchange server ping frames.
  - Binance forcibly closes WebSocket connections after 24 hours. Implement a **proactive rollover reconnect** (e.g., around 23h50m) and classify expected 24h rollovers separately from unexpected disconnects so they do not trigger false `pipeline_health` incidents.
  - Validate connectivity in Stage 0 against both `stream.binance.com` and the market-data-only host `data-stream.binance.vision` (useful if the primary host is geo-restricted).
- **Gap detection & watermark-safe backfill**:
  - Track the last emitted `aggTradeId` per symbol (`nextId != lastId + 1` indicates a gap). On collector startup after a crash/restart, optionally seek the latest Kafka record per symbol to recover `lastAggTradeId` before resuming (or log a gap on cold restart).
  - **Short disconnect** (e.g., under 60 seconds / bounded ID gap): On reconnect, **buffer incoming live WebSocket messages in memory**, fetch the missing ID range via `GET /api/v3/aggTrades?fromId=...`, emit the backfilled events (`backfilled = true`) to Kafka in ID order, and then deduplicate and drain the buffered live messages. This prevents Flink's watermark from jumping ahead of the outage and dropping backfilled events as late data.
  - **Long disconnect** (above the short-gap threshold or REST rate limit): Record a `pipeline_health` gap event (`gap_from_id`, `gap_to_id`), reset continuity, and resume live streaming—emitting stale alerts minutes after an outage is worse than surfacing a clear feed-gap alert.
- **Feed liveness**: Track `last_message_time` per symbol (and overall) to emit a `stale_feed` health event if the entire exchange stream goes silent.

### 4.3 Kafka

- **Single-node KRaft mode** from Stage 1 (no ZooKeeper dependency).
- **Topics & partition counts**:
  - `agg-trades` (**6 partitions**, 7-day retention): Keyed by `symbol` so per-symbol ordering is preserved within a partition. Choosing 6 partitions upfront avoids resizing later (changing partition count breaks `hash(symbol) % N` ordering), divides evenly across local Flink parallelism (`1`, `2`, `3`, `6`) in Stage 5 with 20–30 symbols, and leaves empty partitions in Stage 1–4—exercising `WatermarkStrategy.withIdleness(...)` early. Kafka is the single source of truth for raw-event replay and gap inspection.
  - `rule-changes` (**1 partition**, **log-compacted**): Keyed by `rule_key` (`symbol:rule_name` or global rule ID). Rule volume is tiny, and a single partition guarantees a strict global order of rule version updates across all broadcast subtasks.
  - `agg-trades-replay` (**6 partitions**): Dedicated topic used in Stage 5 to replay recorded slices at 10×/50×/max speed without polluting live offsets.
- **Producer & consumer durability settings**:
  - Collector producer: `acks=all`, `enable.idempotence=true` (automatic retries without reordering or duplicates), explicit send-callback error tracking into `pipeline_health`, and `producer.flush()` on graceful shutdown.
  - Flink consumer: `enable.auto.commit=false` so Kafka offsets are committed atomically with Flink checkpoints rather than on a background timer.
  - *Local vs. production note*: Local Docker runs 1 broker (`replication.factor=1`), so wiping the broker volume loses unconsumed data. In a production multi-broker cluster (3+ brokers), pair `acks=all` with `replication.factor=3`, `min.insync.replicas=2`, and `unclean.leader.election.enable=false`.

### 4.4 Flink Pipeline, Event Time, and State Design

- **Event time & watermarks**:
  - Extract timestamps from exchange `tradeTime` (`T`).
  - Use `WatermarkStrategy.forBoundedOutOfOrderness(...)` with a delay chosen after measuring actual feed lateness in Stage 1–2 (not guessed up front).
  - Enable **`withIdleness(Duration)`** (e.g., 15–30s). When Kafka has multiple partitions and Stage 5 adds quieter altcoins, an idle partition would otherwise freeze the watermark for the entire job (including `BTCUSDT`). Tune the idle timeout alongside `allowedLateness` so a partition waking up after an idle pause does not silently lose its first trade.
  - *Quiet symbols vs. total silence*: In Flink, watermarks advance per subtask/operator, not per key. With `withIdleness`, a quiet symbol's open window still closes as long as other symbols keep trading. Windows only stop advancing if the *entire* feed stops—handled cleanly by the collector's `stale_feed` health check and Redis TTL rather than injecting synthetic heartbeats that complicate replay determinism.
- **Stage 1 operator — 1-minute sliding window**:
  - Use native `SlidingEventTimeWindows.of(Time.minutes(1), Time.seconds(10))`. A **10-second slide** (6 windows per trade) halves late-event re-firing amplification compared to a 5-second slide (12 windows per trade).
  - Use an **event-time-aware `AggregateFunction`** paired with a `ProcessWindowFunction`. Because trades inside a window can arrive out of order, the accumulator explicitly tracks `(minEventTime, minAggTradeId, firstPrice)` and `(maxEventTime, maxAggTradeId, lastPrice)`—never arrival order—guaranteeing identical `first_price` and `last_price` between live runs and replays.
  - Keep `allowedLateness` tight (calibrated from observed lateness) to limit sliding-window re-firing overhead. Trades arriving past `allowedLateness` are routed to a **late-event side output** and counted in `pipeline_health`.
- **Stage 2 operator — Baseline, features, broadcast rules, and suppression**:
  - `windowMetrics.keyBy(WindowMetric::getSymbol).connect(broadcastRules)` into a single **`KeyedBroadcastProcessFunction`**.
  - **Non-overlapping minute-boundary state**: Maintain a keyed `MapState<Long, MinuteSummary>` updated **only when `windowEnd % 60_000 == 0`** (pruned to keep the last N minutes, e.g., 60 minutes). This solves three problems at once:
    1. **Eliminates rolling-baseline autocorrelation**: Rolling mean and standard deviation are computed over independent 1-minute buckets rather than overlapping 10s slides.
    2. **Idempotent late-event corrections**: A late update to a minute-boundary window overwrites the same `windowEnd` key instead of double-counting.
    3. **5m and 15m Redis features for free**: Derives 5-minute and 15-minute price changes directly from the stored minute-boundary closes with tiny O(1) keyed state—no extra raw-trade sliding windows needed.
- **Serialization discipline**:
  - Use `BigDecimal` (supported natively by Flink's `BigDecSerializer`, not Kryo) for prices, quantities, turnover, and exact threshold comparisons. Convert to `double` only for rolling mean, standard deviation (`Math.sqrt`), and z-score math.
  - Use standard Flink POJOs (public no-arg constructor, getters/setters) and call `env.getConfig().disableGenericTypes()` in `flink-job` to fail fast if any type accidentally falls back to Kryo.

### 4.5 Storage Split

| Store | Data | Access Pattern | Why This Store |
| --- | --- | --- | --- |
| **Kafka** | Raw `@aggTrade` log (7d retention) + compacted `rule-changes` | Sequential append, keyed ordering, offset rewind / replay | Decoupling and reproducible replay without bloating time-series storage |
| **InfluxDB 2.x** | `window_metrics` (90d), `pipeline_health` (30d) | Time-range scans per symbol, automatic bucket retention | Built for Grafana charts and threshold tuning; zero raw-trade cardinality issues |
| **Redis** | Latest symbol snapshot (price, 1m/5m/15m change, baseline) with TTL | Sub-millisecond point lookups per symbol | Fast current-state reads; TTL prevents stale data looking live |
| **MySQL** | `alerts` history, versioned `rules` config | Relational filtering, updates, unique constraints | ACID config updates and queryable/filterable alert audit log |

### 4.6 Time-Series Storage: InfluxDB 2.x

InfluxDB 2.x stores **only aggregated metrics and pipeline health**—not raw trades. Keeping raw trades out of InfluxDB avoids duplicating Kafka's 7-day replay log, eliminates same-millisecond timestamp overwrites (and high-cardinality `trade_id` tags), and prevents InfluxDB write load from backpressuring Flink during Stage 5 load tests.

| Measurement | Timestamp | Tags | Fields | Starting Retention |
| --- | --- | --- | --- | --- |
| `window_metrics` | Window end time (`event_time`) | `symbol`, `window_size` | `first_price`, `last_price`, `high`, `low`, `volume`, `turnover`, `trade_count`, `price_change`, `vwap`, `contains_backfilled` | 90 days |
| `pipeline_health` | Event time of problem | `symbol`, `event_type`, `source` | `gap_from_id`, `gap_to_id`, `late_count`, `reconnect_count`, `stale_ms` | 30 days |

In InfluxDB 2.x, a point is uniquely identified by `(measurement, tag set, timestamp)`. Rewriting a `window_metrics` point for the same `(symbol, window_size, window_end)` after a late update or checkpoint recovery replaces that point cleanly. Confirm overwrite semantics in integration tests for the pinned InfluxDB 2.x image.

---

## 5. Core Functions

### 5.1 Window Metrics

For each symbol and 1-minute sliding window (10s slide):

- `first_price` and `last_price` ordered by `(tradeTime, aggTradeId)`, and intra-window `price_change = (last - first) / first`.
- `high`, `low`, `volume`, `turnover`, `trade_count`.
- `vwap = turnover / volume`.
- `contains_backfilled` flag (true if any trade in the window was REST-backfilled).

For the **non-overlapping 1-minute baseline buckets** (`windowEnd % 60_000 == 0`), compute close-to-close return `(last_t - last_{t-1}) / last_{t-1}` so price jumps occurring across a minute boundary are not missed in the baseline distribution.

### 5.2 Anomaly Rules and Event-Time Suppression

Rules progress from simple to adaptive:

1. **Fixed price move** (Stage 1): `|price_change| > threshold`.
2. **Volume surge** (Stage 4): Current 1m window volume exceeds the symbol's recent 1m baseline by a configured multiplier / z-score.
3. **Rolling return z-score** (Stage 4): Current 1m return exceeds `mean + k * stddev` of the symbol's non-overlapping 1m baseline buckets (requires a minimum warm-up count of buckets before alerting).
4. **VWAP deviation** (Stage 4): `|last_price - vwap| / vwap` exceeds threshold.
5. **Combined severity** (Stage 4): Simultaneous price anomaly and volume surge escalates severity (`WARN` → `CRITICAL`).

All thresholds, multipliers, and warm-up counts are starting values tuned from stored `window_metrics`, not pre-claimed optimal constants.

**Alert record fields**: `symbol`, `rule_name`, `rule_version`, `severity`, `event_time`, `window_start`, `window_end`, `observed_value`, `threshold_or_baseline`, `contains_backfilled`, `is_late_updated`, `created_at`, `updated_at`.

**Repeat suppression contract**:
- Track `(lastAlertWindowEnd, lastAlertSeverity)` in keyed state per **`(symbol, rule_name)`** (intentionally *without* `rule_version`, so tuning a threshold mid-move does not spam duplicate notifications).
- Compare cooldown in **event time** (`windowEnd - lastAlertWindowEnd < cooldownMs`), never wall-clock time, so accelerated replays produce identical alert counts to live runs.
- **Same `windowEnd` (late-event re-fire)**: Allowed through to update the MySQL row in place (`is_late_updated = true`) **without** re-sending external notifications.
- **Severity escalation within cooldown** (`WARN` → `CRITICAL`): Bypasses cooldown, persists, and notifies.
- **Same or lower severity on a new `windowEnd` within cooldown**: Suppressed (counted in suppression metrics).

### 5.3 Dynamic Rule Updates and Replay Determinism

- **Propagation (`MySQL → Kafka → Flink`)**: Rules live in a versioned MySQL table (`rule_version` monotonically incremented on every update). A lightweight `rule-publisher` polls MySQL for new versions and publishes full rule definitions to the log-compacted Kafka `rule-changes` topic. This keeps MySQL as the single source of truth with zero dual-write split-brain and zero Debezium operational overhead.
- **Cold-start race protection**: In Flink, a `BroadcastStream` runs in processing time and `open()` cannot write to `BroadcastState`. To prevent early window metrics from being evaluated against empty state on a fresh start without a checkpoint, `KeyedBroadcastProcessFunction.open()` loads the current rule snapshot from MySQL into an in-memory fallback map. During `processElement`, Flink reads from `BroadcastState` whenever it contains a rule with `version > fallbackVersion`, otherwise falling back to the `open()` snapshot.
- **Replay determinism**: Because broadcast updates are not aligned with event time, replay mode accepts a `--pinned-rule-version` (or static rule snapshot) flag and ignores live `rule-changes`, ensuring two replays of the same trade slice evaluate identically.

### 5.4 Latest Features in Redis

Updated **once per 10-second window slide** (not per raw trade) to keep Redis I/O bounded under load tests. Each symbol key (`market:latest:<symbol>`) is a Redis Hash storing:

- `latest_price`, `price_change_1m`, `price_change_5m`, `price_change_15m`, `volume_1m`, `volume_baseline_mean`, `event_time`.

Updates run through an **atomic Redis Lua script** (`EVALSHA`) that compares `incoming_event_time >= stored_event_time`: if newer (or absent), it executes `HSET` and refreshes the `TTL` (e.g., 120s); otherwise it is a no-op. This prevents retries, recoveries, or replays from overwriting fresh state with stale values.

### 5.5 Pipeline Health Signals

Tracked in InfluxDB `pipeline_health` separately from market anomalies:

- Unexpected WebSocket disconnects (excluding planned 24h rollovers).
- Unbackfilled `aggTradeId` gaps (long disconnects).
- Stale feed (`now - last_message_time > threshold`).
- Kafka consumer lag.
- Sink write failures.
- Late-event side-output count.

---

## 6. Failure Handling and Correctness

### 6.1 Checkpoints and Delivery Semantics

Enable incremental Flink checkpoints (e.g., RocksDB or HashMap state backend with local filesystem/volume checkpoint storage) so operator state and Kafka consumer offsets recover atomically.

Delivery guarantee: **at-least-once processing + idempotent sinks**. Do not claim end-to-end exactly-once; explain clearly why idempotent external writes are simpler and more reliable here than distributed two-phase commit across three heterogeneous stores.

### 6.2 Idempotent Sinks

- **MySQL (`alerts`)**: Unique index on `(symbol, rule_name, rule_version, window_end)` using `INSERT ... ON DUPLICATE KEY UPDATE observed_value = VALUES(...), severity = VALUES(...), is_late_updated = VALUES(...), updated_at = NOW()`.
- **Redis**: Atomic Lua script enforcing `incoming_event_time >= stored_event_time` plus TTL.
- **InfluxDB 2.x**: Deterministic `(measurement, tags, window_end)` point identity replaces existing points on replay or late update.

### 6.3 Hot-Key Skew

With 20–30 symbols, `BTCUSDT` and `ETHUSDT` dominate event volume under `keyBy(symbol)`.

1. Measure per-symbol throughput and per-subtask busy time in Stage 5 first.
2. Only if measurements show real subtask skew, introduce a two-stage local-salted partial aggregation (`symbol + salt` → combine by `symbol`) for hot symbols. Do not add salting prematurely for two symbols.

### 6.4 Replay Consistency

Replaying the same recorded `agg-trades` Kafka slice twice with `--pinned-rule-version` must produce identical `window_metrics` and identical `alerts` (same counts, timestamps, and values). Any discrepancy indicates non-determinism in ordering, watermarks, suppression, or state handling and is treated as a bug.

### 6.5 End-to-End Message-Loss Analysis

| Hop | Potential Loss Vector | Mitigation / Visibility |
| --- | --- | --- |
| **Binance WS → Collector** | Network drop, slow-consumer disconnect, or collector crash losing in-memory `lastAggTradeId` | Short disconnects (< 60s): buffer live WS + REST backfill by `aggTradeId`. Crash restart: recover `lastAggTradeId` from Kafka tail or log gap. Long disconnects: emit `pipeline_health` gap event (never silent). |
| **Collector → Kafka** | Fire-and-forget `send()`, `acks=0`, unhandled callback errors, abrupt shutdown, or local single-broker volume loss | `acks=all`, `enable.idempotence=true`, callback error counters, `producer.flush()` on shutdown. (Production: 3+ brokers, `RF=3`, `min.insync.replicas=2`, `unclean.leader.election.enable=false`.) |
| **Kafka Retention** | Flink downtime exceeds 7-day topic retention or disk cap | Monitor Kafka consumer lag in `pipeline_health`. |
| **Kafka → Flink** | Independent consumer auto-commit skipping records on crash; trades past `allowedLateness` or aggressive `withIdleness` | `enable.auto.commit=false` (offsets managed by Flink checkpoints); dropped late events routed to **late-event side output** and counted in `pipeline_health`. |
| **Flink → External Sinks** | Swallowing sink exceptions or unflushed async writes completing a checkpoint while failing in flight | Flush batches on `snapshotState()` and propagate unrecoverable sink errors (after bounded retries) so Flink restarts from the last checkpoint and replays into idempotent sinks. |

---

## 7. Testing Strategy

Testing is structured across three layers so correctness does not rely on waiting for live crypto volatility:

1. **Fast deterministic operator unit tests (Flink Test Harnesses)**:
   - Use `KeyedOneInputStreamOperatorTestHarness` and `KeyedTwoInputStreamOperatorTestHarness` to drive synthetic event-time streams and explicit watermarks.
   - Verify: out-of-order `first_price`/`last_price` ordering, `withIdleness` watermark advancement, late-event window updates vs. side-output routing, non-overlapping 1m baseline updates (including late-update idempotency), 5m/15m close lookups, broadcast rule hot-swaps, `open()` cold-start fallback, and event-time suppression (cooldown, same-window upsert, severity escalation).
2. **End-to-end determinism & recovery tests (Flink `MiniCluster`)**:
   - Replay a recorded Binance `@aggTrade` slice twice with a pinned rule version and assert byte-for-byte identical outputs.
   - Trigger a checkpoint/savepoint, restart the job mid-slice, and assert zero lost windows and identical final alert output.
3. **Sink contract integration tests (Testcontainers)**:
   - **MySQL**: Verify duplicate inserts and late-event upserts on `(symbol, rule_name, rule_version, window_end)`.
   - **Redis**: Verify the Lua script rejects older `event_time`, accepts newer `event_time`, and expires keys after TTL.
   - **Kafka**: Verify symbol-keyed partitioning and compacted `rule-changes` behavior.

---

## 8. What to Measure

"Real time" requires measured numbers alongside test conditions (symbol count, slide interval, watermark delay, live vs. replay).

### 8.1 Three-Part Latency Breakdown (p50 / p99)

Instead of a single conflated latency number, measure three distinct segments:

1. **Feed lag (live only)**: `collector_receive_time - exchange_trade_time`. Captures network delay plus local-vs-Binance clock skew (note NTP sync status when reporting).
2. **Detection lag (live only)**: `alert_write_time - window_end`. Explicitly shows the freshness cost of watermark delay plus pipeline processing.
3. **Pipeline processing latency (live & replay)**: `alert_write_time - window_trigger_time`. Measures pure Flink evaluation + sink write speed once the watermark fires the window (remains valid even when replaying days-old data).

### 8.2 System & Correctness Metrics

- Throughput: sustained and peak `@aggTrade`/sec (live multi-symbol and accelerated replay).
- Backpressure: per-operator busy/backpressured ratio in Flink Web UI during replay.
- Checkpoint duration and state size under load.
- Gap count, unexpected reconnect count, planned 24h rollover count, and late-event side-output count.
- Alert counts per rule before and after repeat suppression.

---

## 9. Implementation Stages (3–5 Weeks Spare Time)

### Stage 0: Environment & Connectivity (1–2 days)
- Scaffold multi-module Java project (`common`, `collector`, `flink-job`, `rule-publisher`).
- Create Docker Compose with KRaft Kafka, InfluxDB 2.x, and Grafana.
- Verify stable WebSocket connectivity to Binance (`stream.binance.com` / `data-stream.binance.vision`) and REST reachability for `/api/v3/aggTrades`.
- **Done when**: A minimal collector prints live `BTCUSDT` `@aggTrade` messages cleanly.

### Stage 1: End-to-End Core Loop with Kafka (~1 week)
- Collector streams `BTCUSDT` and `ETHUSDT` `@aggTrade` events into Kafka `agg-trades`.
- Flink job reads Kafka, computes event-time 1-minute sliding windows (10s slide) with an event-time-aware `AggregateFunction`, logs fixed-threshold alerts, and writes `window_metrics` to InfluxDB 2.x.
- Build initial Grafana panels (price, volume, VWAP, 1m price change).
- **Done when**: Live Grafana charts update smoothly and lowering the threshold emits alerts.

### Stage 2: Checkpoints, Watermarks, Late Data & Replay Determinism (3–5 days)
- Enable Flink checkpoints and `WatermarkStrategy.withIdleness(...)`.
- Measure observed feed lateness, configure `allowedLateness`, and route dropped late events to the side output → InfluxDB `pipeline_health`.
- Add `disableGenericTypes()` and write Stage 2 operator harness + `MiniCluster` replay determinism and checkpoint-restart tests.
- **Done when**: Restarting Flink recovers Kafka offsets without gaps, late events appear in `pipeline_health`, and two replays of a recorded slice match identically.

### Stage 3: Sinks, Event-Time Suppression & Gap Recovery (3–5 days)
- Add MySQL and Redis to Docker Compose.
- Implement MySQL alert sink (`INSERT ... ON DUPLICATE KEY UPDATE`) and event-time repeat suppression (cooldown, same-window upsert, severity escalation).
- Implement Redis atomic Lua sink (per-slide updates, event-time guard, TTL) and initial Grafana alert table from MySQL.
- Implement collector short-disconnect buffer-and-REST-backfill, long-disconnect gap recording, stale-feed check, and planned 24h rollover handling.
- Add Testcontainers tests for MySQL upsert and Redis Lua contracts.
- **Done when**: Forced disconnects either backfill cleanly without late drops (short) or log a gap (long), Redis state expires when stopped, and sink tests pass.

### Stage 4: Adaptive Rules & Dynamic Broadcast Config (~1 week)
- Implement keyed minute-boundary `MapState` (`windowEnd % 60_000 == 0`) for close-to-close baseline returns, volume baseline, and 5m/15m Redis features.
- Add volume surge, rolling z-score, VWAP deviation, and combined severity rules.
- Build `rule-publisher` (MySQL → compacted Kafka `rule-changes`) and `KeyedBroadcastProcessFunction` with `open()` MySQL fallback and `--pinned-rule-version` replay flag.
- Cover hot rule swaps, baseline updates, and cold-start fallback in Flink test harnesses.
- **Done when**: Updating a threshold in MySQL takes effect without restarting Flink, alerts record `rule_version`, and pinned replays remain deterministic.

### Stage 5: Scale Check, Notifications & Write-Up (3–5 days)
- Run a **20–30 symbol live soak** and build the **accelerated Kafka replay CLI** (`agg-trades-replay` at 10×/50×/max speed with original timestamps).
- Record all Section 8 metrics (3-part latency, throughput, backpressure, checkpoint duration, per-subtask skew). Apply salted partial aggregation *only* if skew is measured.
- Add one rate-limited notification channel (e.g., webhook / Telegram / Slack) that skips same-`windowEnd` late-update re-notifications.
- Publish README startup guide, rule definitions, Grafana screenshots, and measured results with exact test conditions.
- **Done when**: Someone else can launch the stack from the README and every latency/scale claim is backed by recorded run data.

---

## 10. Interviewer Q&A Readiness

- **Why Kafka and Flink for two symbols?** Two symbols are Stage 1's verification loop. Kafka provides durable buffering and reproducible replay; Flink provides event-time windows, keyed state, and checkpoint recovery. Scale claims are backed only by Stage 5's 20–30 symbol soak and accelerated replay benchmarks.
- **Why `@aggTrade` instead of `@trade`?** Both REST backfill endpoints are public, so `@aggTrade` is chosen to collapse multi-fill market sweeps into single events, reduce noise and REST backfill weight, and keep monotonic per-symbol IDs (`aggTradeId`).
- **How do you prevent backfilled trades from being dropped by Flink's watermark?** On short disconnects, the collector buffers live WS messages briefly, fetches missing IDs via REST, emits them to Kafka in order, and then drains the buffer. On long disconnects, it logs a `pipeline_health` gap instead of injecting stale trades into real-time alerting.
- **What happens if one Kafka partition goes quiet?** `WatermarkStrategy.withIdleness(...)` marks quiet partitions idle so they do not stall the global watermark for active pairs like `BTCUSDT`.
- **How do you compute rolling baselines without sliding-window overlap distortion?** Downstream of the 1m/10s sliding window, keyed `MapState` updates only on non-overlapping minute boundaries (`windowEnd % 60_000 == 0`), using close-to-close returns. That same state also supplies 5m/15m Redis features and handles late updates idempotently.
- **How do dynamic rules avoid cold-start races and keep replays deterministic?** A polling publisher syncs versioned MySQL rules to a compacted Kafka topic. Flink loads initial rules from MySQL in `open()` as a fallback overridden by newer `BroadcastState` versions. Replay mode pins a fixed rule version.
- **Why no raw trades in InfluxDB?** Kafka (7d retention) already serves as the raw-event replay log. Keeping InfluxDB focused on `window_metrics` and `pipeline_health` avoids millisecond timestamp collisions, high-cardinality tags, and Flink sink backpressure.
- **Is the pipeline exactly-once?** No—at-least-once processing with Flink checkpoints plus idempotent sinks (MySQL `ON DUPLICATE KEY UPDATE`, Redis atomic Lua event-time guard, InfluxDB deterministic point identity).
- **How do you handle duplicate alerts from sliding windows and late events?** Event-time suppression keyed by `(symbol, rule_name)` prevents sliding-window spam and keeps replays identical to live runs; same-`windowEnd` late updates upsert MySQL without re-notifying; higher severity bypasses cooldown.
- **How did you test event-time correctness without waiting for a market crash?** Flink operator test harnesses with synthetic timestamps/watermarks, `MiniCluster` replay-determinism and checkpoint-restart tests, and Testcontainers for MySQL/Redis/Kafka sink contracts.

---

## 11. Possible Extensions (Post-Stage 5 Only)

- Order book / best bid-ask (`@bookTicker`) for spread widening and liquidity-drop monitoring.
- Offline alert evaluation comparing historical alerts against subsequent 5m/15m price paths (rule precision/recall analysis, not a trading strategy claim).
- Lightweight REST query API over Redis latest features and MySQL alert history.
- Simulated account with mock positions and exposure limits evaluated against live prices (explicitly labeled as simulated risk checks).

---

## 12. Limits to Keep in Mind

- Binance enforces WebSocket connection limits, message rates, 24h forced disconnects, and REST IP weights—respect rate limits during backfill and multi-symbol tests.
- Watermark delay, `withIdleness` timeout, `allowedLateness`, suppression cooldown, baseline multipliers, and retention periods in this doc are **starting choices**, not measured results.
- Never present this project as production risk control or claim unmeasured latency or throughput.
