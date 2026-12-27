# High Availability (HA) Architecture

This document summarizes the **HA hardening** implemented across the streaming and risk-gateway tiers, alongside the recommended data-tier HA configuration for cloud/GKE deployments.

---

## 1. End-to-End HA Matrix

| Layer | Mechanism Implemented / Designed | Guarantees |
|---|---|---|
| **Ingestion (`collector` + Flink)** | Active-Active `collector` pods + Flink [AggTradeDeduplicationFunction.java](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/flink-job/src/main/java/com/crypto/monitor/flink/dedup/AggTradeDeduplicationFunction.java) | Run 2 `collector` pods simultaneously on the same symbols without double-counting `WindowMetric` volume or `tradeCount`; bounded `MapState<Long, Long>` evicted via event-time cleanup timers (`600s` default). |
| **Loop 1 Pre-Trade Risk (`risk-gateway`)** | Stateless Active-Active pods backed by [RedisLuaOmsStateStore.java](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/risk-gateway/src/main/java/com/crypto/monitor/risk/RedisLuaOmsStateStore.java) (`--ha-state-store=redis`, default) | Eliminates single-gateway SPOF and restart position drift; atomic Redis Lua scripts enforce cross-pod exposure reservation, zero double-fills, and cross-pod `CANCEL_ALL` behind a plain Kubernetes `Service`. |
| **Audit Logging (`risk-gateway` -> Flink)** | Kafka `risk-audit` topic ([KafkaRiskAuditStore.java](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/risk-gateway/src/main/java/com/crypto/monitor/risk/KafkaRiskAuditStore.java), `--audit-store=kafka` default) + idempotent Flink [MySqlRiskAuditSink.java](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/flink-job/src/main/java/com/crypto/monitor/flink/risk/MySqlRiskAuditSink.java) (`INSERT IGNORE` on unique `audit_id`) | Zero MySQL writes on the gateway hot path, zero lost rows on `kill -9`, survives multi-hour MySQL outages with zero drops, and supports multi-consumer compliance archival. |
| **Loop 2 Stream Processing (`flink-job`)** | Keyed checkpoints, `execId` dedup, atomic Redis Lua upserts, MySQL `ON DUPLICATE KEY UPDATE`, plus Kubernetes HA (`2` JobManagers + GCS state) | Exactly-once / idempotent sink convergence across TaskManager or JobManager failovers. |
| **Message Bus (`kafka`)** | 3-broker KRaft `StatefulSet` (`podManagementPolicy: Parallel`, `RF=3`, `min.insync.replicas=2`, `kafka-pdb` `minAvailable=2`) | Tolerates 1 broker crash or rolling restart with automatic partition leader election and zero acknowledged-write loss (`acks=all`); future Strimzi upgrade documented in ADR-5. |
| **Rule Publishing (`rule-publisher`)** | Safe Active-Active or standby pods (`rule_version` monotonicity + compacted Kafka `rule-changes`) | Flink ignores stale/duplicate rule versions; collector/pipeline keeps running on last known rules even if MySQL polling pauses. |

---

## 2. How Stateless `risk-gateway` HA Works (`--ha-state-store=redis`)

```mermaid
flowchart LR
    LB["Load Balancer / K8s Service"] --> GW1["risk-gateway Pod A (32 HTTP threads)"]
    LB --> GW2["risk-gateway Pod B (32 HTTP threads)"]

    GW1 -- "EVALSHA (LUA_RESERVE_ORDER / FILL / CANCEL)" --> REDIS["Redis HA (Ledger, Pending, Marks, Control State)"]
    GW2 -- "EVALSHA (Atomic Single-Threaded Execution)" --> REDIS

    GW1 -- "Async Kafka (simulated-orders, risk-audit)" --> KAFKA["Kafka (sim-orders, sim-fills, risk-commands, risk-audit)"]
    GW2 -- "Async Kafka (simulated-orders, risk-audit)" --> KAFKA
    GW1 -- "Sync acks=all (.get())" --> KAFKA
    GW2 -- "Sync acks=all (.get())" --> KAFKA

    KAFKA -- "risk-audit -> Idempotent Batch Sink" --> FLINK["Flink PortfolioRiskJob (MySqlRiskAuditSink)"]
    FLINK --> MYSQL["MySQL (risk_audit_log, risk_events)"]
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

### ADR-2: Durable Kafka `risk-audit` Topic vs. In-Memory Async Batched MySQL Queue
- **Chosen (Upgraded Default)**: Publish audit events asynchronously (`linger.ms=5`, `acks=all`) to Kafka `risk-audit` ([KafkaRiskAuditStore.java](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/risk-gateway/src/main/java/com/crypto/monitor/risk/KafkaRiskAuditStore.java), `--audit-store=kafka`), and persist idempotently into MySQL `risk_audit_log` inside Flink's `PortfolioRiskJob` ([MySqlRiskAuditSink.java](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/flink-job/src/main/java/com/crypto/monitor/risk/MySqlRiskAuditSink.java)) using `INSERT IGNORE` keyed on unique `audit_id`.
- **Retained Fallback (`--audit-store=mysql-async`)**: Non-blocking bounded producer-consumer batch writer ([AsyncBatchedRiskAuditStore.java](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/risk-gateway/src/main/java/com/crypto/monitor/risk/AsyncBatchedRiskAuditStore.java)) with `ArrayBlockingQueue(16_384)` for lightweight single-service deployments where decoupling through Kafka is not desired (with its known ~50 ms hard-crash RAM window and queue-full drops during multi-minute MySQL outages).
- **Why Kafka Won**: Survives `kill -9` pod crashes, buffers multi-hour MySQL downtime on Kafka brokers with zero dropped audit logs, keeps MySQL completely off `risk-gateway`'s trading path, and allows future compliance sinks (GCS/S3 Parquet) to consume the same stream.

### ADR-3: Kafka Producer Criticality Split (Sync `.get()` vs. Async Batched Callbacks)
- **Implemented**: [KafkaRiskEventPublisher.java](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/risk-gateway/src/main/java/com/crypto/monitor/risk/KafkaRiskEventPublisher.java) configures `acks=all`, `enable.idempotence=true`, `linger.ms=5`, and splits delivery by criticality:
  - **Critical ledger & kill-switch events (`simulated-fills`, `risk-commands`)**: synchronous `.get(10s)` that logs `ERROR`, increments `criticalPublishFailures`, and throws `RiskEventPublishException` (HTTP `503 KAFKA_PUBLISH_FAILED`) instead of silently swallowing failures.
  - **High-volume order lifecycle & audit events (`simulated-orders`, `risk-audit`)**: non-blocking async `producer.send(record, callback)` with `acks=all` broker confirmation and `asyncPublishSuccesses` / `asyncPublishFailures` telemetry.

### ADR-4: Active-Active `collector` + Flink `aggTradeId` Dedup vs. Active-Passive Collector
- **Chosen**: Run 2+ Active-Active `collector` pods emitting identical Binance streams and deduplicate inside Flink ([AggTradeDeduplicationFunction.java](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/flink-job/src/main/java/com/crypto/monitor/flink/dedup/AggTradeDeduplicationFunction.java)) using bounded keyed `MapState<Long, Long>` cleared by event-time cleanup timers (`600s` default window).
- **Rejected — Active-Passive `collector` with K8s `Lease` + Externalized Cursor**: Standby pod takes seconds to detect leader loss, reconnect WebSocket, and backfill from last Redis cursor, whereas Active-Active A/B feeds maintain continuous zero-gap ingestion on single-pod failure.

### ADR-5: Kafka HA on Kubernetes — 3-Broker KRaft `StatefulSet` vs. Strimzi Operator vs. Managed Kafka
- **Chosen (Option 1 — Implemented in [02-kafka.yaml](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/infra/k8s/02-kafka.yaml))**: Native 3-broker Apache Kafka 4.1.2 KRaft `StatefulSet` (`podManagementPolicy: Parallel`, per-ordinal `KAFKA_NODE_ID` & `KAFKA_ADVERTISED_LISTENERS`, `replication-factor=3`, `min.insync.replicas=2`, `PodDisruptionBudget` `minAvailable: 2`, and soft pod anti-affinity). Paired with `acks=all` producers (`collector`, `risk-gateway`), committed messages survive any single broker failure with zero loss and automatic partition leader failover.
- **Why Option 1 Now**: Adds zero extra operator footprint to the cluster, directly teaches KRaft quorum & ISR durability mechanics, and uses soft anti-affinity so it runs cleanly on the existing 2-node GKE dev cluster (surviving pod restarts) and spreads 1-broker-per-node automatically when scaled to `3` nodes (or across 3 zones for full node/AZ-loss quorum tolerance).
- **Deferred Future Upgrade (Option 2 — Strimzi Kafka Operator)**: Install Strimzi (`Kafka` + `KafkaNodePool` + `KafkaTopic` CRDs) when moving toward production SRE automation — gains declarative topic management, automated rolling certificate/TLS/mTLS rotation, Prometheus JMX exporters, and Cruise Control partition rebalancing at the cost of running an additional operator.
- **Deferred Alternative (Option 3 — Managed Kafka / Confluent Cloud / GCP Managed Kafka)**: Zero broker/quorum operations for production multi-AZ HA, intentionally skipped to keep cloud lab spend low on Spot GKE.
