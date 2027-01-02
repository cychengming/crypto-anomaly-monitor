# Stage 8 Design: Closed-Loop ML Risk Guard & Real-Time Alerting

> [!NOTE]
> **Status**: Proposed (PR 1 of Stage 8). Design finalized via interactive requirements review.

---

## 1. Goal & Product Value Loop

Stages 1–7 built two strong but decoupled subsystems:
- **Stage 7 (`flink-job`)**: Computes live 7-feature snapshots and scores every warmed-up symbol in real time with an embedded ONNX Isolation Forest (`market-anomaly-iforest-v1`), writing `ml_anomaly_score` to InfluxDB and Redis (`market:latest:<symbol>`).
- **Stage 6 (`risk-gateway`)**: Enforces Active-Active pre-trade risk checks (atomic Redis Lua OMS reservation, fail-closed stale-quote checks, account kill-switches, and `acks=all` Kafka publishing).

Until now, those two loops did not talk to each other: an ONNX `CRITICAL` market spike (such as a sudden flash crash or abnormal thin-book jump) logged an alert to MySQL/Grafana, while `risk-gateway` continued accepting full-size risk-increasing orders on that symbol at `1.0x` notional limits.

**Stage 8 closes that loop** and turns the engine into a unified **ML-driven pre-trade risk guard with real-time alerting**:
1. **Stateful per-symbol ML risk regime** inside Flink with immediate escalation and cooldown/hysteresis anti-flapping.
2. **Tiered pre-trade enforcement** in `risk-gateway` (`WARN` throttles order notional by 50%; `CRITICAL` blocks new risk-increasing entries while always allowing `reduceOnly` exits) plus an operator REST override API.
3. **Rich real-time Telegram & Discord alerting** on `WARN`, `CRITICAL`, and `RECOVERY` regime transitions.
4. **Live Grafana UX polish & 1-command demoability** (fixed severity colors, Symbol Risk Regime panel, and optional disabled-by-default K8s simulated trader).

---

## 2. Finalized Architecture Decisions

| Area | Decision | Rationale |
|---|---|---|
| **Pre-Trade Enforcement** | Tiered per-symbol guard (`WARN` = 50% `maxOrderNotional`; `CRITICAL` = block risk-increasing entries) | Nuanced protection during moderate turbulence without halting unrelated symbols or trapping open positions |
| **Position Exits** | Always allow `reduceOnly=true` orders during `WARN` and `CRITICAL` *(subject to standard `HALTED` account kill-switch)* | Prevents locking users/algos into losing positions during market stress |
| **Recovery Policy** | Immediate escalation + cooldown hysteresis auto-recovery (default `120s` clean `NORMAL` windows) + operator REST override | Eliminates 10s-window flapping while letting regimes heal automatically or be forced by operators |
| **Redis Propagation** | Piggyback `ml_regime`, `ml_regime_reason`, `ml_regime_updated_at` onto `market:latest:<symbol>` + optional `risk:symbol:override:<symbol>` | Zero extra Redis round-trips on the normal `RedisMarkPriceProvider` hot path |
| **Real-Time Alerting** | Auto-detected **Telegram Bot API** + **Discord Webhook** rich notifications on regime transitions (`WARN`, `CRITICAL`, `RECOVERY`) | Immediate actionable mobile/chat visibility without flooding channels during cooldown holds |
| **Fail-Closed Safety** | Redis read failures on market quote or override key deny risk-increasing entries while permitting `reduceOnly` exits | Preserves Active-Active safety guarantees when dependencies degrade |
| **Grafana & Demoability** | Fix ML severity colors (`NORMAL`=green, `WARN`=orange, `CRITICAL`=red), add Symbol Risk Regime panel, add `replicas: 0` `13-sim-trader.yaml` | Eliminates `No data` out-of-the-box dashboards during live demos without costing resources at idle |

---

## 3. End-to-End Architecture & Data Flow

```mermaid
flowchart LR
    BIN["Binance @aggTrade -> Collector -> Kafka (agg-trades)"] --> ONNX["Flink OnnxAnomalyScoringFunction"]
    ONNX --> SM["Keyed SymbolRegimeState (NORMAL / WARN / CRITICAL)"]

    SM -- "ARGV[13..15] Lua Upsert" --> REDIS_MKT["Redis market:latest:SYMBOL"]
    SM -- "ml_regime_transitions" --> INFLUX["InfluxDB -> Grafana Regime & Color-Fixed ML Panels"]
    SM -- "WARN / CRITICAL / RECOVERY" --> ALERT["Alerting Sink (Telegram Bot API + Discord Webhook)"]

    OP["Operator REST API"] -- "POST /api/v1/risk/symbols/SYMBOL/override" --> GW["risk-gateway (Active-Active Pods)"]
    GW -- "risk:symbol:override:SYMBOL + TTL" --> REDIS_OVR["Redis Override Hash"]
    GW -- "risk-audit (acks=all)" --> KAFKA_AUD["Kafka risk-audit -> MySQL Audit"]

    CLIENT["Trader / sim-trader (optional replicas=0)"] -- "POST /api/v1/orders" --> GW
    REDIS_MKT --> GW
    REDIS_OVR --> GW
```

---

## 4. Per-Symbol ML Regime State Machine (`flink-job`)

### 4.1 States & Ranks

| Regime | Rank | Trigger Condition | Effect on `risk-gateway` (Risk-Increasing Orders) | Effect on `reduceOnly=true` Exits |
|---|---:|---|---|---|
| `NORMAL` | `0` | Baseline default / recovered after cooldown | `1.0x` account `maxOrderNotional` | Allowed |
| `WARN` | `1` | ONNX score `>= warnThreshold` (and `< criticalThreshold`) | `maxOrderNotional * mlWarnNotionalMultiplier` (default `0.5`) | Allowed |
| `CRITICAL` | `2` | ONNX score `>= criticalThreshold` | Blocked (`ML_ANOMALY_CIRCUIT_BREAKER`, HTTP `422`) | Allowed |

### 4.2 Transition & Hysteresis Rules

Inside `OnnxAnomalyScoringFunction`, each symbol maintains keyed Flink state (`ValueState<SymbolRegimeState>`):
1. **Warmup & Backfill Guard:** Windows that are still warming up (`!baselineWarmedUp`) or marked `containsBackfilled == true` do **not** advance or trip the regime state machine (prevents replay/reconnect bursts from false-tripping live guards).
2. **Immediate Escalation:**
   - Any non-backfilled ONNX classification above current rank immediately transitions `NORMAL -> WARN`, `WARN -> CRITICAL`, or `NORMAL -> CRITICAL`.
   - Updates `lastAnomalyTime = eventTime`, clears `cleanNormalSince = 0`, and emits a `SymbolRegimeTransitionEvent`.
3. **Anomaly Refresh During Cooldown:**
   - If the symbol is already in `WARN` or `CRITICAL` and another `WARN`/`CRITICAL` window arrives:
     - Same-level re-observation refreshes `lastAnomalyTime = eventTime` and resets `cleanNormalSince = 0`.
     - If in `CRITICAL` and a `WARN` window arrives, the symbol **stays in `CRITICAL`** until cooldown completes (no instant drop on single ticks), refreshing `lastAnomalyTime` if `eventTime` is newer.
4. **Cooldown & Hysteresis Auto-Recovery:**
   - When a clean `NORMAL` window (`score < warnThreshold`) arrives while in `WARN` or `CRITICAL`:
     - If `cleanNormalSince == 0`, set `cleanNormalSince = eventTime`.
     - Once `(eventTime - cleanNormalSince) >= mlRegimeCooldownMs` (configured via `--ml-regime-cooldown-ms`, default `120000` ms = 2 minutes), transition directly back to `NORMAL` and emit a `RECOVERY` `SymbolRegimeTransitionEvent`.
   - Repeated clean `NORMAL` windows while already `NORMAL` emit **zero** transition events (silent steady state).

### 4.3 Strict Flink POJOs (`pipeline.generic-types=false`)

Per `AGENTS.md`, all stream and keyed-state types remain plain Java POJOs (public no-arg constructor, getters/setters for every field) and must have round-trip serialization coverage added in `AggTradeEventSerializationTest`:

- **`SymbolRegimeState`** (keyed `ValueState` POJO in `common`):
  - `String symbol`
  - `String regime` (`NORMAL` | `WARN` | `CRITICAL`)
  - `long lastAnomalyTime`
  - `long lastTransitionTime`
  - `long cleanNormalSince`
  - `double lastAnomalyScore`
  - `String reason`
  - `String modelVersion`
- **`SymbolRegimeTransitionEvent`** (Flink output stream / side-output POJO in `common`):
  - `String transitionId`
  - `String symbol`
  - `String previousRegime`
  - `String newRegime`
  - `double anomalyScore`
  - `String modelVersion`
  - `String reason`
  - `long eventTime`
  - `BigDecimal priceChange1m`
  - `BigDecimal volume1m`
- **`SymbolFeatureSnapshot` additions** (backward-compatible fields + `copy()` preservation):
  - `String mlRegime`
  - `String mlRegimeReason`
  - `long mlRegimeUpdatedAt`

---

## 5. Active-Active Redis & Pre-Trade Risk Contracts (`risk-gateway`)

### 5.1 Redis Schema

1. **Market & Live Regime Hash (`market:latest:<symbol>`)**
   - `RedisLatestStateSink.LUA_UPSERT_SCRIPT` extends its atomic `incomingTs >= storedTs` Lua guard with:
     - `ARGV[13]`: `ml_regime` (deleted if blank)
     - `ARGV[14]`: `ml_regime_reason` (deleted if blank)
     - `ARGV[15]`: `ml_regime_updated_at` (deleted if blank)
   - `RedisMarkPriceProvider` already runs `HGETALL market:latest:<symbol>` on every pre-trade evaluation, so reading `ml_regime`, `ml_regime_reason`, and `ml_regime_updated_at` adds **zero extra Redis network round-trips**.
   - Staleness behavior: if `market:latest:<symbol>` is missing or `stale` (`> maxMarkAgeMs`), existing `STALE_MARKET_DATA` fail-closed protection already rejects risk-increasing orders.

2. **Operator Symbol Override Hash (`risk:symbol:override:<symbol>`)**
   - Fields: `regime` (`NORMAL` | `WARN` | `CRITICAL`), `reason`, `actor`, `updated_at`.
   - When `ttlSeconds > 0`, Redis sets `EXPIRE <key> <ttlSeconds>` so temporary manual pins or waivers self-expire cleanly.

### 5.2 Effective Regime Precedence & Fail-Closed Semantics

For any order on `<symbol>`:
1. **Fail-Closed Override Check:** Read `risk:symbol:override:<symbol>`.
   - If Redis throws a connection/read error, fail closed to effective regime **`CRITICAL`** (`ML_OVERRIDE_STORE_UNAVAILABLE`) for risk-increasing orders; `reduceOnly=true` orders remain allowed.
2. **Resolution Order:**
   - Active `risk:symbol:override:<symbol>` (when present and valid) **overrides** Flink's automatic `ml_regime`.
   - Otherwise use `ml_regime` from `market:latest:<symbol>` (missing/blank defaults to `NORMAL`).
3. **Order Decision Matrix (`PreTradeRiskEngine`):**
   - `reduceOnly == true`: bypass ML notional throttling and `CRITICAL` entry block (still respects normal `HALTED` account kill-switch and position checks).
   - Risk-increasing order under `WARN`: apply `effectiveMaxOrderNotional = accountLimits.maxOrderNotional * mlWarnNotionalMultiplier` (default `0.5`, configurable via `--ml-warn-notional-multiplier`). If order notional exceeds `effectiveMaxOrderNotional`, reject with **`HTTP 422`**, reason code `ML_WARN_NOTIONAL_THROTTLED`, and audit to Kafka `risk-audit`.
   - Risk-increasing order under `CRITICAL`: reject immediately with **`HTTP 422`**, reason code `ML_ANOMALY_CIRCUIT_BREAKER`, and audit to Kafka `risk-audit`.

### 5.3 Operator REST Endpoints (`RiskGatewayHttpServer`)

- **`GET /api/v1/risk/symbols/{symbol}`**
  Returns JSON status combining Redis market state + override state:
  ```json
  {
    "symbol": "SOLUSDT",
    "latestPrice": "184.25",
    "mlAnomalyScore": 0.1421,
    "mlModelVersion": "v1",
    "autoRegime": "CRITICAL",
    "autoReason": "ONNX score 0.1421 >= critical threshold 0.1200",
    "autoUpdatedAt": 1798903946000,
    "overrideActive": false,
    "overrideRegime": null,
    "overrideTtlSeconds": null,
    "effectiveRegime": "CRITICAL",
    "notionalMultiplier": 0.0,
    "entriesBlocked": true
  }
  ```
- **`POST /api/v1/risk/symbols/{symbol}/override`**
  - Set override: `{"regime": "NORMAL", "reason": "Verified false-positive rebalance flow", "actor": "operator", "ttlSeconds": 600}`
  - Clear override: `{"clear": true, "reason": "Resume automatic ML guard", "actor": "operator"}`
  - Synchronously logs an audit record to Kafka `risk-audit` (`acks=all` fail-loud semantics preserved per `AGENTS.md`).

---

## 6. Real-Time Alerting (Telegram Bot API + Discord Webhook)

Extend Flink's notification pipeline so both `SymbolRegimeTransitionEvent` (`WARN`, `CRITICAL`, `RECOVERY`) and `ThresholdAlert` events can push actionable notifications while retaining rate-limiting and dedup:

1. **Trigger Rules (Low-Noise):**
   - Emit on state transitions: `NORMAL -> WARN`, `WARN -> CRITICAL`, `NORMAL -> CRITICAL`, and `* -> NORMAL` (`RECOVERY`).
   - Do **not** re-alert on every 10s sliding window while a symbol remains latched in `WARN`/`CRITICAL` during cooldown.
2. **Channel Auto-Detection & Formatting:**
   - **Discord Webhook** (`DISCORD_WEBHOOK_URL`, or `--webhook-url` matching Discord webhook hosts): JSON payload with color-coded Discord embeds (`#F97316` orange for `WARN`, `#EF4444` red for `CRITICAL`, `#22C55E` green for `RECOVERY`), fields for symbol, ML score, regime transition, protective action (e.g., `50% maxOrderNotional` or `Entries Blocked`), 1m price change, and volume.
   - **Telegram Bot API** (`TELEGRAM_BOT_TOKEN` + `TELEGRAM_CHAT_ID`): `POST https://api.telegram.org/bot<TOKEN>/sendMessage` with clean formatted text containing symbol, badge (`[WARN]` / `[CRITICAL]` / `[RECOVERY]`), score, active `risk-gateway` enforcement, and timestamp.
   - **Generic Webhook Compatibility:** Preserve existing generic JSON webhook behavior for arbitrary `--webhook-url` HTTP endpoints.
3. **Secrets Hygiene:**
   - Credentials (`DISCORD_WEBHOOK_URL`, `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`) are supplied strictly via Kubernetes `Secret` (`crypto-monitor-secrets`) / environment variables / `.env` (git-ignored) and never committed or logged. Replace `<PLACEHOLDER>` values only in local `.env` or GitHub Actions Secrets.

---

## 7. Grafana UX Polish & Optional K8s Demo Traffic

1. **Grafana Dashboard Fixes (`infra/grafana/provisioning/dashboards/json/crypto-anomaly-overview.json`):**
   - Add explicit series color overrides on the **ML Anomaly Score** and **ML Inference Latency** panels so `severity="NORMAL"` is green, `severity="WARN"` is orange, and `severity="CRITICAL"` is red.
   - Add a **Symbol Risk Regime** status/table panel querying InfluxDB `ml_regime_transitions` / latest regime state so operators can see every watched symbol's live protection tier alongside price/ML panels.
2. **Optional K8s Simulated Trader (`infra/k8s/13-sim-trader.yaml`):**
   - Deploy `sim-trader` (`risk-gateway --mode=simulate`) with `enableServiceLinks: false` and default **`replicas: 0`** (disabled by default so normal GKE runs don't generate noise or consume CPU).
   - Scale to `1` replica (`kubectl -n crypto-monitor scale deploy/sim-trader --replicas=1`) whenever demoing live Portfolio Risk equity/PnL panels + live ML throttling rejections in `risk-gateway` logs & `risk_audit_log`.

---

## 8. Incremental PR Roadmap & Verification Plan

| PR | Scope | Key Verification |
|---|---|---|
| **PR 1** *(this PR)* | `docs/stage8-ml-risk-guard-design.md` + `README.md` link | Markdown & Mermaid syntax review; PR checks green |
| **PR 2** (`flink-job` + `common`) | `SymbolRegimeState`, `SymbolRegimeTransitionEvent`, `SymbolFeatureSnapshot` fields, `OnnxAnomalyScoringFunction` state machine, `RedisLatestStateSink` Lua `ARGV[13..15]`, InfluxDB regime sink | `AggTradeEventSerializationTest` POJO round-trips; Flink keyed operator-harness unit tests (escalation, cooldown recovery, backfill/warmup bypass, out-of-order monotonic Lua guard) |
| **PR 3** (`risk-gateway`) | `SymbolRiskOverrideStore` (`Redis` + in-memory), `RedisMarkPriceProvider` regime parsing, `PreTradeRiskEngine` tiered throttling + fail-closed override guard, `/api/v1/risk/symbols/*` endpoints & `risk-audit` logging | Unit + mock/Testcontainers Redis tests covering `WARN` 50% rejection, `CRITICAL` block, `reduceOnly` bypass, TTL expiry, and Redis outage fail-closed behavior |
| **PR 4** (`alerts` + `grafana` + `k8s`) | Telegram & Discord rich formatters + unit/WireMock tests, Grafana color overrides + Regime panel, `infra/k8s/13-sim-trader.yaml` (`replicas: 0`) | Mock HTTP tests for Telegram/Discord payloads & rate-limiting; JSON/YAML validation; live GKE test drill with `sim-trader` (`replicas=1`) and artificial `CRITICAL` override |
