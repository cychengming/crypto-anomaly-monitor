# Stage 6 Design: Simulated Pre-Trade & Post-Trade Portfolio Risk

> [!IMPORTANT]
> **Positioning Notice**: All accounts, cash balances, orders, fills, and leverage limits in Stage 6 are **simulated** (for architectural verification and portfolio risk engineering), while market prices (`BTCUSDT`, `ETHUSDT`, etc.) are **real live Binance Spot `@aggTrade` feeds**. This is not connected to any live brokerage or real order execution venue.

---

## 1. Two-Loop Risk Architecture

Real trading infrastructure separates pre-trade gating (synchronous, inline, < 5 ms) from post-trade portfolio risk monitoring (asynchronous, continuous streaming in Flink):

```mermaid
flowchart LR
    CLIENT["Client / --mode=simulate"] -- "POST /api/v1/orders" --> GW["risk-gateway (Loop 1: Per-Account Lock, In-Flight Reservation)"]
    REDIS["Redis (market:latest:*, risk:control:*, risk:portfolio:*)"] -. "Mark Price + TTL Fail-Closed + Control State" .-> GW
    GW -- "sim-orders / sim-fills" --> KAFKA["Kafka (KRaft)"]
    TRADES["agg-trades (Live Prices)"] --> FLINK_RISK["Flink PortfolioRiskJob (Loop 2: Broadcast Mark + Keyed Accounts)"]
    KAFKA --> FLINK_RISK
    FLINK_RISK --> INFLUX["InfluxDB (portfolio_risk)"]
    FLINK_RISK --> REDIS
    FLINK_RISK --> MYSQL["MySQL (risk_events, risk_audit_log)"]
    FLINK_RISK -- "risk-commands (CANCEL_ALL)" --> KAFKA
    KAFKA -- "CANCEL_ALL" --> GW
    GW -- "Audit & Reconcile" --> MYSQL
```

---

## 2. Loop 1 — Synchronous Pre-Trade Risk (`risk-gateway`)

Every `POST /api/v1/orders` runs sequentially under a per-account `ReentrantLock` in `PreTradeRiskEngine`:

1. **Order validation**: Non-blank account/symbol, valid side (`BUY` / `SELL`), type (`MARKET` / `LIMIT`), positive quantity.
2. **Order-rate throttle**: Sliding 1-second timestamp queue vs. `max_orders_per_sec` (`ORDER_RATE_LIMIT`).
3. **Latched control check (`risk:control:<accountId>`)**:
   - `HALTED`: Rejects all new orders (`ACCOUNT_HALTED`).
   - `REDUCE_ONLY`: Rejects any risk-increasing order (`REDUCE_ONLY_ACTIVE`), allowing only risk-reducing closes (`abs(projectedQty) < abs(currentQty)` and same-direction reduction).
4. **Fail-closed stale market data**: Reads `market:latest:<symbol>` from Redis (which expires via TTL). If missing or older than `maxMarkAgeMs`, rejects risk-increasing orders (`STALE_MARK_PRICE`) while permitting risk-reducing closes.
5. **Price collar**: For `LIMIT` orders, verifies `|limitPrice - markPrice| / markPrice <= priceCollarPct` (`PRICE_COLLAR_BREACH`).
6. **Fat-finger caps**: Enforces `quantity <= maxOrderQty` (`MAX_ORDER_QTY_EXCEEDED`) and `orderNotional <= maxOrderNotional` (`MAX_ORDER_NOTIONAL_EXCEEDED`).
7. **In-flight exposure reservation**: Projected position and gross exposure include **both filled positions and all currently `PENDING` orders** for the account, blocking concurrent race overshoots against `max_symbol_notional`, `max_gross_notional`, and `initial_equity * max_leverage` (`SYMBOL_EXPOSURE_EXCEEDED`, `GROSS_EXPOSURE_EXCEEDED`, `MAX_LEVERAGE_EXCEEDED`).
8. **Two-step order lifecycle**:
   - Step 1: `APPROVED` -> stored in `pendingOrders` (`PENDING`), published to Kafka `simulated-orders`, and recorded in MySQL `risk_audit_log`.
   - Step 2: Filled via scheduled auto-fill or explicit `POST /api/v1/orders/{id}/fill` -> updates internal ledger with Weighted Average Cost, releases pending reservation, and emits `SimulatedFillEvent` to Kafka `simulated-fills`. Pending orders can also be canceled via `POST /api/v1/orders/{id}/cancel` or global `CANCEL_ALL`.

---

## 3. Loop 2 — Streaming Post-Trade Portfolio Risk (`PortfolioRiskJob`)

- **Streams**:
  - Keyed by `accountId`: `simulated-fills` unioned with `risk-commands` (`RESET_CONTROL`).
  - Broadcast: live `agg-trades` throttled per symbol (`500 ms` via `MarkPriceThrottleFunction`) to `MarkPriceTick`.
- **Ledger & Math**:
  - Deduplicates fills by `execId` via keyed `MapState<String, Long>`.
  - Maintains net position + Weighted Average Entry Price per symbol:
    - Increasing / opening adds weighted notional cost; reducing / closing realizes PnL and credits cash; flipping across zero realizes closed PnL and opens the remainder at fill price.
  - Marks all open positions to latest broadcast `MarkPriceTick` to compute `unrealizedPnl`, `grossExposure`, `netExposure`, `equity`, `peakEquity`, `drawdownPct`, and `marginUtilization`.
- **3-Tier Latched Escalation Ladder**:
  - `drawdownPct >= warnDrawdownPct` (or `marginUtilization >= 0.70`) -> emits `WARN` risk event.
  - `drawdownPct >= reduceOnlyDrawdownPct` (or `marginUtilization >= 0.90`) -> latches `REDUCE_ONLY` (sticky in Redis + state).
  - `drawdownPct >= haltDrawdownPct` (or `marginUtilization >= 1.00`) -> latches `HALTED` and emits `RiskCommandEvent(CANCEL_ALL)` on Kafka `risk-commands`.
  - Latched `REDUCE_ONLY` and `HALTED` **never auto-clear on price bounces**; they clear only on explicit operator `POST /api/v1/risk/accounts/{id}/reset` (`actor` + `reason` audited in MySQL), which writes `ACTIVE` to Redis and publishes `RESET_CONTROL` to Flink.

---

## 4. Audit & OMS-vs-Flink Reconciliation

- **`risk_audit_log`** (MySQL append-only): Records every `ORDER_APPROVED`, `ORDER_REJECTED`, `ORDER_CANCELED`, `CONTROL_RESET`, and `RECONCILIATION_DRIFT` event.
- **`PositionReconciler`**: Periodically compares `risk-gateway` internal ledger gross exposure against Flink's `risk:portfolio:<accountId>` in Redis (when no orders are `PENDING`) and emits `RECONCILIATION_DRIFT` if divergence exceeds tolerance.
