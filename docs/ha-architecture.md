# High Availability (HA) Architecture

This document summarizes the **HA hardening** implemented across the streaming and risk-gateway tiers, alongside the recommended data-tier HA configuration for cloud/GKE deployments.

---

## 1. End-to-End HA Matrix

| Layer | Mechanism Implemented / Designed | Guarantees |
|---|---|---|
| **Ingestion (`collector` + Flink)** | Active-Active `collector` pods + Flink [AggTradeDeduplicationFunction.java](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/flink-job/src/main/java/com/crypto/monitor/flink/dedup/AggTradeDeduplicationFunction.java) | Run 2 `collector` pods simultaneously on the same symbols without double-counting `WindowMetric` volume or `tradeCount`; bounded `MapState<Long, Long>` evicted via event-time cleanup timers (`600s` default). |
| **Loop 1 Pre-Trade Risk (`risk-gateway`)** | Stateless Active-Active pods backed by [RedisLuaOmsStateStore.java](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/risk-gateway/src/main/java/com/crypto/monitor/risk/RedisLuaOmsStateStore.java) (`--ha-state-store=redis`, default) | Eliminates single-gateway SPOF and restart position drift; atomic Redis Lua scripts enforce cross-pod exposure reservation, zero double-fills, and cross-pod `CANCEL_ALL` behind a plain Kubernetes `Service`. |
| **Audit Logging (`risk-gateway`)** | Lock-free [AsyncBatchedRiskAuditStore.java](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/risk-gateway/src/main/java/com/crypto/monitor/risk/AsyncBatchedRiskAuditStore.java) (`16,384` bounded queue + JDBC batch commits) | Eliminates the `synchronized` global MySQL monitor lock and per-order TCP handshake; noisy-neighbor bad orders cannot stall healthy accounts during MySQL latency spikes. |
| **Loop 2 Stream Processing (`flink-job`)** | Keyed checkpoints, `execId` dedup, atomic Redis Lua upserts, MySQL `ON DUPLICATE KEY UPDATE`, plus Kubernetes HA (`2` JobManagers + GCS state) | Exactly-once / idempotent sink convergence across TaskManager or JobManager failovers. |
| **Rule Publishing (`rule-publisher`)** | Safe Active-Active or standby pods (`rule_version` monotonicity + compacted Kafka `rule-changes`) | Flink ignores stale/duplicate rule versions; collector/pipeline keeps running on last known rules even if MySQL polling pauses. |

---

## 2. How Stateless `risk-gateway` HA Works (`--ha-state-store=redis`)

```mermaid
flowchart LR
    LB["Load Balancer / K8s Service"] --> GW1["risk-gateway Pod A (32 HTTP threads)"]
    LB --> GW2["risk-gateway Pod B (32 HTTP threads)"]

    GW1 -- "EVALSHA (LUA_RESERVE_ORDER / FILL / CANCEL)" --> REDIS["Redis HA (Ledger, Pending, Marks, Control State)"]
    GW2 -- "EVALSHA (Atomic Single-Threaded Execution)" --> REDIS

    GW1 -- "Async Kafka Events" --> KAFKA["Kafka (sim-orders, sim-fills, risk-commands)"]
    GW2 -- "Async Kafka Events" --> KAFKA

    GW1 -- "Non-blocking Bounded Queue" --> AUDIT["AsyncBatchedRiskAuditStore -> JDBC Batch Commit"]
    GW2 -- "Non-blocking Bounded Queue" --> AUDIT
    AUDIT --> MYSQL["MySQL (risk_audit_log)"]
```

### Redis Key Layout per Account
- `risk:oms:{<accountId>}:ledger` — `cash_balance`, `realized_pnl`
- `risk:oms:{<accountId>}:positions` — `symbol -> net_qty`
- `risk:oms:{<accountId>}:avg_entry` — `symbol -> weighted_avg_entry_price`
- `risk:oms:{<accountId>}:pending` — `orderId -> encoded pending order`
- `risk:oms:{<accountId>}:rate` — `ZSET` tracking 1-second sliding order timestamps
- `risk:oms:order_index` — `orderId -> accountId` lookup for cross-pod `/fill` and `/cancel`
- `risk:control:<accountId>` — monotonic latched `ACTIVE` / `REDUCE_ONLY` / `HALTED`

---

## 3. Production Data-Tier HA Targets (Beyond Local Docker)

1. **Kafka**: 3+ brokers across 3 AZs (`replication.factor=3`, `min.insync.replicas=2`).
2. **Redis**: Redis Sentinel (1 primary + 2 replicas) or GCP Memorystore HA (`Standard Tier`) so failover preserves `risk:oms:*`, `risk:control:*`, and `market:latest:*`.
3. **MySQL**: Cloud SQL Regional HA (Primary + semi-sync Standby).
4. **Time-Series Metrics**: InfluxDB 2.x OSS works single-node locally; for multi-AZ HA + high cardinality, target TimescaleDB HA or ClickHouse `ReplicatedMergeTree`.

---

## 4. Architecture Decision Records (ADRs & Deferred Options)

This section documents the engineering trade-offs evaluated during HA design — including alternatives deliberately rejected or deferred for now so future maintainers know **why** and **when to revisit them**.

### ADR-1: Redis Lua Atomic OMS vs. Distributed Lock Leases vs. Active-Passive Sharding
- **Chosen**: Stateless Active-Active `risk-gateway` pods backed by atomic Redis Lua scripts ([RedisLuaOmsStateStore.java](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/risk-gateway/src/main/java/com/crypto/monitor/risk/RedisLuaOmsStateStore.java), default `--ha-state-store=redis`), plus a lock-shortened single-JVM fallback ([InMemoryOmsStateStore.java](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/risk-gateway/src/main/java/com/crypto/monitor/risk/InMemoryOmsStateStore.java), `--ha-state-store=memory`).
- **Rejected — Redis Distributed Locks (`SETNX` / Redlock)**: Acquiring/releasing external lock leases adds extra network RTTs per order and introduces GC-pause lease-expiry split-brain unless downstream stores validate monotonic fencing tokens. Redis Lua executes read + check + reserve atomically in one single-threaded server step with zero lease timers.
- **Deferred — Active-Passive Sharded Gateway Pods + Kafka Replay**: Keeping OMS ledgers purely in JVM RAM per consistent-hashed `accountId` shard with Kubernetes `Lease` leader election and Kafka failover replay achieves sub-100μs hot-path latency, at the cost of leader-election/fencing/replay complexity. Revisit if moving to ultra-low-latency HFT requirements.

### ADR-2: In-Memory Async Batched MySQL Queue vs. Kafka `risk-audit` Topic
- **Chosen (Current)**: Non-blocking bounded producer-consumer batch writer ([AsyncBatchedRiskAuditStore.java](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/risk-gateway/src/main/java/com/crypto/monitor/risk/AsyncBatchedRiskAuditStore.java)): `ArrayBlockingQueue(16_384)` + `queue.offer()` (~1 μs on HTTP threads, never blocks trading on DB stalls), dual-trigger flushing (`100` rows or `50 ms`), reused persistent JDBC connection with single-transaction `executeBatch()`, and `flushLock`-guarded graceful drain on `close()`.
- **Deferred (Given up for now) — Dedicated Kafka `risk-audit` Topic + Downstream Sink**: Publishing audit records to Kafka (`linger.ms=5`, `acks=all`) and writing to MySQL / GCS / S3 Parquet via Flink or Kafka Connect.
- **Accepted Trade-offs**:
  1. Hard process crash (`kill -9` / `OOMKill`) loses up to ~50 ms of buffered in-RAM audit entries (graceful `SIGTERM` drains cleanly via `close()`).
  2. Multi-minute MySQL outages will fill the 16,384-slot buffer and drop new audit logs (`droppedCount`) rather than blocking live orders.
- **When to Revisit**: Regulated zero-loss audit SLA, requirement to survive multi-hour MySQL downtime with zero drops, or multi-consumer compliance archiving (e.g., MySQL + immutable object storage).

### ADR-3: Kafka Producer Sync `.get()` vs. Criticality-Split Async Callbacks
- **Current**: [KafkaRiskEventPublisher.java](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/risk-gateway/src/main/java/com/crypto/monitor/risk/KafkaRiskEventPublisher.java) configures `acks=all` + `enable.idempotence=true` and awaits `.get()` synchronously per event.
- **Deferred Optimization**: Split publishing semantics by event criticality — keep blocking `.get()` (and propagate/alert loudly on failure) for ledger-mutating events (`simulated-fills`, `risk-commands`), while using async batched `producer.send(record, callback)` (`linger.ms=5`, `acks=all`) for high-volume non-blocking audit/telemetry events. Revisit if per-thread Kafka RTT becomes the dominant gateway throughput bottleneck at 10k+ accounts.

### ADR-4: Active-Active `collector` + Flink `aggTradeId` Dedup vs. Active-Passive Collector
- **Chosen**: Run 2+ Active-Active `collector` pods emitting identical Binance streams and deduplicate inside Flink ([AggTradeDeduplicationFunction.java](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/flink-job/src/main/java/com/crypto/monitor/flink/dedup/AggTradeDeduplicationFunction.java)) using bounded keyed `MapState<Long, Long>` cleared by event-time cleanup timers (`600s` default window).
- **Rejected — Active-Passive `collector` with K8s `Lease` + Externalized Cursor**: Standby pod takes seconds to detect leader loss, reconnect WebSocket, and backfill from last Redis cursor, whereas Active-Active A/B feeds maintain continuous zero-gap ingestion on single-pod failure.
