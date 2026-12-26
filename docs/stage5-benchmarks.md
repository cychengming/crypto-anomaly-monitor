# Stage 5 Benchmark Report & Scalability Measurements

All measurements below were collected on **2026-12-26** using real Binance Spot `@aggTrade` streams and a local `1,454,930`-record Kafka replay slice.

---

## 1. Test Environment & Fixed Conditions

| Parameter | Value |
| --- | --- |
| **Host OS & JVM** | Windows host, Eclipse Temurin JDK 21 (`-Xmx512m` collector / `-Xmx768m` Flink) |
| **Docker Compose Services** | Single-node KRaft Kafka `4.1.2` (`agg-trades` / `agg-trades-replay` with 6 partitions), InfluxDB `2.7.12`, MySQL `8.4.13`, Redis `7.4.12-alpine`, Grafana `12.4.10` |
| **Window Definition** | 1-minute sliding window, 10-second slide (`SlidingEventTimeWindows.of(1m, 10s)`) |
| **Watermarks & Lateness** | `forBoundedOutOfOrderness(5s)`, `allowedLateness(5s)`, `withIdleness(15s)` |
| **Checkpointing** | `AT_LEAST_ONCE`, `10,000 ms` interval, `RETAIN_ON_CANCELLATION` |
| **Flink Parallelism** | `--parallelism=2` |
| **Redis Sink Batching (Fix #1)** | Pipelined Jedis `EVALSHA` Lua + per-symbol coalescing (`--redis-batch-size=50`, `--redis-flush-ms=1000`) |
| **Symbols (20 Binance Spot Pairs)** | `BTCUSDT`, `ETHUSDT`, `BNBUSDT`, `SOLUSDT`, `XRPUSDT`, `DOGEUSDT`, `ADAUSDT`, `AVAXUSDT`, `LINKUSDT`, `DOTUSDT`, `TRXUSDT`, `LTCUSDT`, `BCHUSDT`, `UNIUSDT`, `ATOMUSDT`, `XLMUSDT`, `NEARUSDT`, `APTUSDT`, `FILUSDT`, `AAVEUSDT` |

---

## 2. Benchmark 1 — 20-Symbol Live Soak (~65 Seconds)

- **Configuration**: Collector (`--proxy=http://127.0.0.1:7890`) -> Kafka `agg-trades` -> Flink (`--starting-offsets=latest`, `--dynamic-rules-enabled=false`, `--price-change-threshold=0.0005`, InfluxDB + MySQL + Redis enabled).

### Collector Feed Continuity & Lag

| Metric | Observed Value | Notes |
| --- | --- | --- |
| Total trades received / published | `6,360` received / `6,359` sent | `0` Kafka failures (`kafkaFailed=0`) |
| Peak ingest rate | `154.7 @aggTrade/sec` | 10s interval window rates ranged `33.2 – 154.7/sec` |
| Feed lag (`collectorReceiveTime - tradeTime`) | `min=-29 ms`, `p50=-25 ms`, `p99=41 ms`, `max=42 ms` (steady-state); initial connect burst `p99=105 ms`, `max=524 ms` | Negative values reflect ~25 ms local Windows vs. Binance server NTP clock offset |
| Reconnects / 24h Rollovers / Gaps | `0` / `0` / `0` | Clean WebSocket session across all 20 streams |
| Active Redis `market:latest:*` keys | `19 / 20` symbols populated within 65s | Bounded pipelined Lua updates with `120s` TTL |

### Per-Subtask Throughput & Hot-Key Skew (Live Soak)

| Stage | Subtask 0 | Subtask 1 | Skew Ratio | Top Symbols |
| --- | --- | --- | --- | --- |
| **Flink Source (`throughput-and-skew-monitor`)** | `1,555` trades (11 symbols, peak `45.8/s`) | `2,782` trades (9 symbols, peak `96.5/s`) | **1.79x** | Subtask 0: `ETHUSDT=928`, `BNBUSDT=237`; Subtask 1: `BTCUSDT=2,395`, `XRPUSDT=124` |
| **Keyed Window / Rule Eval (`keyBy(symbol)`)** *(snapshot at `11:09:32`)* | `34` windows / `6,051` window-trade sum (**91.0%**) | `24` windows / `598` window-trade sum (**9.0%**) | **10.1x** | Subtask 0: `BTCUSDT=3,678`, `ETHUSDT=1,379`, `BNBUSDT=317`; Subtask 1: `SOLUSDT=203`, `DOGEUSDT=133` |

*(No threshold alerts fired during the 65s soak because live 1m moves stayed within `0.0005`, confirming zero false-positive noise under calm conditions.)*

---

## 3. Benchmark 2 — Accelerated Kafka Replay (`--speed=max`, 1.45M Records)

- **Step 1 (`KafkaReplayTool --mode=replay --speed=max`)**: Replayed the full accumulated Kafka `agg-trades` slice (containing overnight 2-symbol volume plus the 20-symbol soak) into `agg-trades-replay`:
  - **Total records replayed**: `1,454,930` across `20` unique symbols
  - **Event-time span**: `70,422,725 ms` (~19.56 hours)
  - **Wall-clock replay duration**: `3,649 ms`
  - **Sustained replay throughput**: **`398,720.2 records/sec`**
- **Step 2 (`flink-job` catch-up)**: Consumed `agg-trades-replay` from `earliest` with `--pinned-rule-version=1 --parallelism=2 --influx-enabled=false --mysql-enabled=false --redis-enabled=true --redis-batch-size=50 --price-change-threshold=0.0005`:
  - **Catch-up duration**: Full `1.45M`-record backlog drained and closed windows emitted within **~6 seconds** (`11:10:59.593` to `11:11:05.2`).
  - **Total windows evaluated**: `13,803` (`8,714,522` cumulative sliding window-trade evaluations).

### Replay Processing Latency Breakdown (`alert_write_time - window_trigger_time`)

| Subtask | Post-Suppression Alerts (`n`) | `min` | `p50` | `p99` | `max` |
| --- | --- | --- | --- | --- | --- |
| **Subtask 0** | `725` | `2 ms` | `61 ms` | `1,531 ms` | `1,534 ms` |
| **Subtask 1** | `1,015` | `0 ms` | `49 ms` | `1,525 ms` | `1,533 ms` |

*(Note: `detectionLagMs = alert_write_time - window_end` spans `95s – 70,469s` as expected when replaying ~19.56 hours of historical data, validating why `processingLatencyMs = alert_write_time - window_trigger_time` is essential for measuring pipeline speed during offline replay.)*

### Event-Time Repeat Suppression Effectiveness

- **Subtask 0**: `2,620` pre-suppression -> `729` post-suppression (`1,891` suppressed = **`72.2%` reduction**, `0` late updates)
  - `FIXED_PRICE_MOVE_1M`: `2,619 -> 728`; `VWAP_DEVIATION_1M`: `1 -> 1`
- **Subtask 1** *(at `11:11:15`)*: `3,613` pre-suppression -> `1,015` post-suppression (`2,598` suppressed = **`71.9%` reduction**, `0` late updates)
  - `FIXED_PRICE_MOVE_1M`: `2,678 -> 752`; `RETURN_ZSCORE_1M`: `171 -> 71`; `VOLUME_SURGE_1M`: `763 -> 191`; `VWAP_DEVIATION_1M`: `1 -> 1`
  - Included combined price anomaly + `VOLUME_SURGE_1M` escalations to `CRITICAL` (e.g., `BTCUSDT` `VOLUME_SURGE_1M` `observed=3.16633857 > 3.0`).

### Keyed Skew Under Full 1.45M Replay

| Subtask | Windows Evaluated | Window-Trade Sum | Top Symbols |
| --- | --- | --- | --- |
| **Subtask 0** | `13,734` | `8,712,099` | `BTCUSDT=5,754,011`, `ETHUSDT=2,951,246`, `BNBUSDT=4,666` |
| **Subtask 1** | `69` | `2,423` | `SOLUSDT=817`, `DOGEUSDT=584`, `AAVEUSDT=308` |

---

## 4. Scalability Takeaways & Engineering Decisions

1. **Sink Pipelining Applied (Fix #1)**: Moving `RedisLatestStateSink` from 1 synchronous network RTT per snapshot to pipelined Jedis `Pipeline` batches (`--redis-batch-size=50`, in-batch coalescing per symbol keeping highest `event_time`) eliminates per-window sink stalls during catch-up bursts and higher symbol counts.
2. **Hot-Key Skew Measured vs. Salting Decision**:
   - Real measurements **confirmed significant key skew** (`10.1x` on the 20-symbol live soak, and `>99%` during catch-up when `BTCUSDT` and `ETHUSDT` hashed to the same key group at `parallelism=2`).
   - However, even with both `BTCUSDT` and `ETHUSDT` colliding on a single Flink subtask, that single subtask processed **~1.45M trades in ~6 seconds (~240k trades/sec)** — over **1,500x headroom** above the 20-symbol live peak of **154.7 trades/sec** — with `p50` pipeline processing latency at **49–61 ms**.
   - **Decision**: Per Section 6.3 of [design-report.md](design-report.md), two-stage salted pre-aggregation (`symbol + salt` -> `symbol`) is **intentionally deferred** until sustained multi-hundred-symbol volume or higher subtask CPU saturation actually warrants the extra shuffle stage.
