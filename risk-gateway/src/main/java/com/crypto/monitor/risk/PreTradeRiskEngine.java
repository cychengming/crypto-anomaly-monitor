package com.crypto.monitor.risk;

import com.crypto.monitor.common.risk.AccountRiskLimits;
import com.crypto.monitor.common.risk.RiskCommandEvent;
import com.crypto.monitor.common.risk.RiskControlState;
import com.crypto.monitor.common.risk.SimulatedFillEvent;
import com.crypto.monitor.common.risk.SimulatedOrderEvent;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Loop 1 synchronous Pre-Trade Risk Gateway engine.
 * Enforces per-account serialized evaluation, in-flight exposure reservation,
 * fail-closed stale-price gating, price collars, fat-finger limits, and latched kill switches.
 */
public final class PreTradeRiskEngine implements AutoCloseable {

    private static final int SCALE = 8;

    public record OrderRequest(
            String accountId,
            String symbol,
            String side,
            String orderType,
            BigDecimal quantity,
            BigDecimal limitPrice,
            boolean reduceOnly) {
    }

    public record OrderDecision(
            boolean accepted,
            int httpStatus,
            SimulatedOrderEvent order) {
    }

    public record PendingOrder(
            String orderId,
            String accountId,
            String symbol,
            String side,
            String orderType,
            BigDecimal quantity,
            BigDecimal limitPrice,
            BigDecimal reservedPrice,
            long submittedAt) {
    }

    public record AccountSnapshot(
            String accountId,
            String controlState,
            BigDecimal cashBalance,
            BigDecimal realizedPnl,
            Map<String, BigDecimal> positions,
            Map<String, BigDecimal> avgEntryPrices,
            List<PendingOrder> pendingOrders,
            BigDecimal reservedGrossExposure) {
    }

    private static final class AccountLedger {
        private final AccountRiskLimits limits;
        private BigDecimal cashBalance;
        private BigDecimal realizedPnl = BigDecimal.ZERO;
        private final Map<String, BigDecimal> positions = new LinkedHashMap<>();
        private final Map<String, BigDecimal> avgEntryPrices = new LinkedHashMap<>();
        private final Map<String, PendingOrder> pendingOrders = new LinkedHashMap<>();
        private final Deque<Long> recentOrderTimes = new ArrayDeque<>();

        private AccountLedger(AccountRiskLimits limits) {
            this.limits = limits;
            this.cashBalance = limits.getInitialEquity();
        }
    }

    private final MarkPriceProvider markPriceProvider;
    private final ControlStateStore controlStateStore;
    private final RiskAuditStore auditStore;
    private final RiskEventPublisher eventPublisher;
    private final long autoFillDelayMs;
    private final ConcurrentHashMap<String, AccountRiskLimits> accountLimitsMap = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AccountLedger> ledgers = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ReentrantLock> accountLocks = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, String> orderToAccount = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, BigDecimal> lastSeenPrices = new ConcurrentHashMap<>();
    private final ScheduledExecutorService autoFillScheduler;

    public PreTradeRiskEngine(
            Map<String, AccountRiskLimits> initialAccounts,
            MarkPriceProvider markPriceProvider,
            ControlStateStore controlStateStore,
            RiskAuditStore auditStore,
            RiskEventPublisher eventPublisher,
            long autoFillDelayMs) {
        if (initialAccounts != null) {
            this.accountLimitsMap.putAll(initialAccounts);
        }
        this.markPriceProvider = markPriceProvider;
        this.controlStateStore = controlStateStore;
        this.auditStore = auditStore;
        this.eventPublisher = eventPublisher;
        this.autoFillDelayMs = autoFillDelayMs;
        this.autoFillScheduler = autoFillDelayMs > 0
                ? Executors.newSingleThreadScheduledExecutor(r -> {
                    Thread t = new Thread(r, "sim-autofill");
                    t.setDaemon(true);
                    return t;
                })
                : null;
    }

    public OrderDecision submitOrder(OrderRequest req) {
        long nowMs = System.currentTimeMillis();
        String orderId = "ord-" + UUID.randomUUID().toString().substring(0, 8);

        if (req == null || isBlank(req.accountId()) || isBlank(req.symbol())) {
            return reject(orderId, req != null ? req.accountId() : "UNKNOWN",
                    req != null ? req.symbol() : "UNKNOWN", req != null ? req.side() : "UNKNOWN",
                    "MARKET", BigDecimal.ZERO, null, null, false,
                    400, "INVALID_REQUEST", "accountId and symbol are required", nowMs);
        }

        String accountId = req.accountId().trim();
        String symbol = req.symbol().trim().toUpperCase(Locale.ROOT);
        String side = req.side() != null ? req.side().trim().toUpperCase(Locale.ROOT) : "";
        String orderType = isBlank(req.orderType()) ? "MARKET" : req.orderType().trim().toUpperCase(Locale.ROOT);
        BigDecimal qty = req.quantity();

        if ((!"BUY".equals(side) && !"SELL".equals(side))
                || (!"MARKET".equals(orderType) && !"LIMIT".equals(orderType))
                || qty == null
                || qty.signum() <= 0) {
            return reject(orderId, accountId, symbol, side, orderType, qty, req.limitPrice(), null,
                    req.reduceOnly(), 400, "INVALID_ORDER_PARAMS", "Invalid side, orderType, or quantity", nowMs);
        }
        if ("LIMIT".equals(orderType) && (req.limitPrice() == null || req.limitPrice().signum() <= 0)) {
            return reject(orderId, accountId, symbol, side, orderType, qty, req.limitPrice(), null,
                    req.reduceOnly(), 400, "INVALID_LIMIT_PRICE", "LIMIT order requires positive limitPrice", nowMs);
        }

        ReentrantLock lock = lockFor(accountId);
        lock.lock();
        try {
            AccountLedger ledger = ledgerFor(accountId);
            AccountRiskLimits limits = ledger.limits;

            // 1. Order-rate throttle (1-second sliding window)
            while (!ledger.recentOrderTimes.isEmpty() && (nowMs - ledger.recentOrderTimes.peekFirst()) >= 1_000L) {
                ledger.recentOrderTimes.pollFirst();
            }
            if (ledger.recentOrderTimes.size() >= limits.getMaxOrdersPerSec()) {
                return reject(orderId, accountId, symbol, side, orderType, qty, req.limitPrice(), null,
                        req.reduceOnly(), 429, "ORDER_RATE_LIMIT",
                        "Exceeded max_orders_per_sec=" + limits.getMaxOrdersPerSec(), nowMs);
            }
            ledger.recentOrderTimes.addLast(nowMs);

            // 2. Check latched kill-switch / control state
            String controlState = controlStateStore.getControlState(accountId);
            if (RiskControlState.HALTED.equals(controlState)) {
                return reject(orderId, accountId, symbol, side, orderType, qty, req.limitPrice(), null,
                        req.reduceOnly(), 423, "ACCOUNT_HALTED", "Account control_state is HALTED", nowMs);
            }

            BigDecimal currentPos = ledger.positions.getOrDefault(symbol, BigDecimal.ZERO);
            BigDecimal signedQty = "BUY".equals(side) ? qty : qty.negate();
            boolean reducing = isRiskReducing(ledger, symbol, currentPos, signedQty);

            if ((RiskControlState.REDUCE_ONLY.equals(controlState) || req.reduceOnly()) && !reducing) {
                return reject(orderId, accountId, symbol, side, orderType, qty, req.limitPrice(), null,
                        req.reduceOnly(), 422, "REDUCE_ONLY_ACTIVE",
                        "Order increases exposure while control_state=" + controlState, nowMs);
            }

            // 3. Fail-closed stale market price check
            Optional<MarkPriceProvider.MarkQuote> markOpt = markPriceProvider.getLatestMark(symbol, nowMs);
            MarkPriceProvider.MarkQuote quote = markOpt.orElse(null);
            if (quote != null && quote.price() != null && quote.price().signum() > 0) {
                lastSeenPrices.put(symbol, quote.price());
            }

            if (quote == null || quote.stale()) {
                if (!reducing) {
                    return reject(orderId, accountId, symbol, side, orderType, qty, req.limitPrice(),
                            quote != null ? quote.price() : null, req.reduceOnly(), 503,
                            "STALE_MARK_PRICE", "Missing or expired Redis mark price; failing closed", nowMs);
                }
            }

            BigDecimal evalPrice = quote != null ? quote.price()
                    : (req.limitPrice() != null ? req.limitPrice() : lastSeenPrices.getOrDefault(symbol, BigDecimal.ONE));

            // 4. Price collar for LIMIT orders
            if ("LIMIT".equals(orderType) && quote != null && quote.price().signum() > 0) {
                BigDecimal deviation = req.limitPrice().subtract(quote.price()).abs()
                        .divide(quote.price(), SCALE, RoundingMode.HALF_UP);
                if (deviation.compareTo(limits.getPriceCollarPct()) > 0) {
                    return reject(orderId, accountId, symbol, side, orderType, qty, req.limitPrice(),
                            quote.price(), req.reduceOnly(), 422, "PRICE_COLLAR_BREACH",
                            "Limit price deviates " + deviation + " > collar " + limits.getPriceCollarPct(), nowMs);
                }
            }

            // 5. Fat-finger order quantity & notional caps (skip for purely reducing unwinds? Still cap qty/notional?
            // Allow risk-reducing unwinds even if notional limit is tight, or check when !reducing)
            BigDecimal orderNotional = qty.multiply(evalPrice);
            if (!reducing && qty.compareTo(limits.getMaxOrderQty()) > 0) {
                return reject(orderId, accountId, symbol, side, orderType, qty, req.limitPrice(),
                        evalPrice, req.reduceOnly(), 422, "MAX_ORDER_QTY_EXCEEDED",
                        "Order qty " + qty + " > max_order_qty " + limits.getMaxOrderQty(), nowMs);
            }
            if (!reducing && orderNotional.compareTo(limits.getMaxOrderNotional()) > 0) {
                return reject(orderId, accountId, symbol, side, orderType, qty, req.limitPrice(),
                        evalPrice, req.reduceOnly(), 422, "MAX_ORDER_NOTIONAL_EXCEEDED",
                        "Order notional " + orderNotional + " > max_order_notional " + limits.getMaxOrderNotional(), nowMs);
            }

            // 6. Projected symbol exposure, gross exposure, and leverage INCLUDING all pending in-flight orders
            if (!reducing) {
                PendingOrder candidate = new PendingOrder(
                        orderId, accountId, symbol, side, orderType, qty, req.limitPrice(), evalPrice, nowMs);
                Map<String, BigDecimal> worstSymbolNotional = computeProjectedSymbolNotional(ledger, candidate);
                BigDecimal projectedSymbol = worstSymbolNotional.getOrDefault(symbol, BigDecimal.ZERO);
                if (projectedSymbol.compareTo(limits.getMaxSymbolNotional()) > 0) {
                    return reject(orderId, accountId, symbol, side, orderType, qty, req.limitPrice(),
                            evalPrice, req.reduceOnly(), 422, "SYMBOL_EXPOSURE_EXCEEDED",
                            "Projected " + symbol + " exposure " + projectedSymbol + " > " + limits.getMaxSymbolNotional(),
                            nowMs);
                }

                BigDecimal projectedGross = BigDecimal.ZERO;
                for (BigDecimal val : worstSymbolNotional.values()) {
                    projectedGross = projectedGross.add(val);
                }
                if (projectedGross.compareTo(limits.getMaxGrossNotional()) > 0) {
                    return reject(orderId, accountId, symbol, side, orderType, qty, req.limitPrice(),
                            evalPrice, req.reduceOnly(), 422, "GROSS_EXPOSURE_EXCEEDED",
                            "Projected gross exposure " + projectedGross + " > " + limits.getMaxGrossNotional(),
                            nowMs);
                }

                BigDecimal maxLeveragedGross = limits.getInitialEquity().multiply(limits.getMaxLeverage());
                if (projectedGross.compareTo(maxLeveragedGross) > 0) {
                    return reject(orderId, accountId, symbol, side, orderType, qty, req.limitPrice(),
                            evalPrice, req.reduceOnly(), 422, "MAX_LEVERAGE_EXCEEDED",
                            "Projected gross " + projectedGross + " > equity*maxLeverage " + maxLeveragedGross,
                            nowMs);
                }
            }

            // 7. Reserve in-flight exposure and publish APPROVED/PENDING order
            PendingOrder pending = new PendingOrder(
                    orderId, accountId, symbol, side, orderType, qty, req.limitPrice(), evalPrice, nowMs);
            ledger.pendingOrders.put(orderId, pending);
            orderToAccount.put(orderId, accountId);

            SimulatedOrderEvent orderEvent = new SimulatedOrderEvent(
                    orderId, accountId, symbol, side, orderType, qty, req.limitPrice(), evalPrice,
                    "PENDING", null, reducing, nowMs);
            eventPublisher.publishOrder(orderEvent);
            auditStore.appendAudit(
                    "ORDER", accountId, orderId, symbol, side, qty, evalPrice,
                    "APPROVED", "OK", "gateway", nowMs);

            if (autoFillScheduler != null) {
                autoFillScheduler.schedule(() -> {
                    try {
                        fillOrder(orderId, null);
                    } catch (Exception ignored) {
                        // Safe best-effort scheduled fill; order may have been canceled already.
                    }
                }, autoFillDelayMs, TimeUnit.MILLISECONDS);
            }

            return new OrderDecision(true, 201, orderEvent);
        } finally {
            lock.unlock();
        }
    }

    public Optional<SimulatedFillEvent> fillOrder(String orderId, BigDecimal overrideFillPrice) {
        String accountId = orderToAccount.get(orderId);
        if (accountId == null) {
            return Optional.empty();
        }
        ReentrantLock lock = lockFor(accountId);
        lock.lock();
        try {
            AccountLedger ledger = ledgers.get(accountId);
            if (ledger == null) {
                return Optional.empty();
            }
            PendingOrder pending = ledger.pendingOrders.remove(orderId);
            if (pending == null) {
                return Optional.empty();
            }
            orderToAccount.remove(orderId);

            long nowMs = System.currentTimeMillis();
            BigDecimal fillPrice = overrideFillPrice != null && overrideFillPrice.signum() > 0
                    ? overrideFillPrice
                    : markPriceProvider.getLatestMark(pending.symbol(), nowMs)
                            .map(MarkPriceProvider.MarkQuote::price)
                            .orElse(pending.reservedPrice());

            applyWeightedAvgFill(ledger, pending.symbol(), pending.side(), pending.quantity(), fillPrice);

            SimulatedFillEvent fill = new SimulatedFillEvent(
                    "exec-" + UUID.randomUUID().toString().substring(0, 8),
                    pending.orderId(),
                    accountId,
                    pending.symbol(),
                    pending.side(),
                    pending.quantity(),
                    fillPrice,
                    BigDecimal.ZERO,
                    nowMs);
            eventPublisher.publishFill(fill);
            return Optional.of(fill);
        } finally {
            lock.unlock();
        }
    }

    public boolean cancelOrder(String orderId, String reason, String actor) {
        String accountId = orderToAccount.get(orderId);
        if (accountId == null) {
            return false;
        }
        ReentrantLock lock = lockFor(accountId);
        lock.lock();
        try {
            AccountLedger ledger = ledgers.get(accountId);
            if (ledger == null) {
                return false;
            }
            PendingOrder removed = ledger.pendingOrders.remove(orderId);
            if (removed == null) {
                return false;
            }
            orderToAccount.remove(orderId);
            long nowMs = System.currentTimeMillis();
            eventPublisher.publishOrder(new SimulatedOrderEvent(
                    removed.orderId(),
                    accountId,
                    removed.symbol(),
                    removed.side(),
                    removed.orderType(),
                    removed.quantity(),
                    removed.limitPrice(),
                    removed.reservedPrice(),
                    "CANCELED",
                    reason,
                    false,
                    nowMs));
            auditStore.appendAudit(
                    "ORDER_CANCEL", accountId, removed.orderId(), removed.symbol(), removed.side(),
                    removed.quantity(), removed.reservedPrice(), "CANCELED", reason, actor, nowMs);
            return true;
        } finally {
            lock.unlock();
        }
    }

    public int cancelAllPendingOrders(String accountId, String reason, String actor) {
        if (isBlank(accountId)) {
            return 0;
        }
        ReentrantLock lock = lockFor(accountId);
        lock.lock();
        try {
            AccountLedger ledger = ledgers.get(accountId);
            if (ledger == null || ledger.pendingOrders.isEmpty()) {
                return 0;
            }
            List<PendingOrder> toCancel = new ArrayList<>(ledger.pendingOrders.values());
            ledger.pendingOrders.clear();
            long nowMs = System.currentTimeMillis();
            for (PendingOrder removed : toCancel) {
                orderToAccount.remove(removed.orderId());
                eventPublisher.publishOrder(new SimulatedOrderEvent(
                        removed.orderId(),
                        accountId,
                        removed.symbol(),
                        removed.side(),
                        removed.orderType(),
                        removed.quantity(),
                        removed.limitPrice(),
                        removed.reservedPrice(),
                        "CANCELED",
                        reason,
                        false,
                        nowMs));
                auditStore.appendAudit(
                        "KILL_SWITCH_CANCEL", accountId, removed.orderId(), removed.symbol(), removed.side(),
                        removed.quantity(), removed.reservedPrice(), "CANCELED", reason, actor, nowMs);
            }
            return toCancel.size();
        } finally {
            lock.unlock();
        }
    }

    public void resetControlState(String accountId, String actor, String reason) {
        long nowMs = System.currentTimeMillis();
        String normalizedActor = isBlank(actor) ? "operator" : actor.trim();
        String normalizedReason = isBlank(reason) ? "Manual operator reset" : reason.trim();

        ReentrantLock lock = lockFor(accountId);
        lock.lock();
        try {
            controlStateStore.forceResetControlState(accountId, normalizedReason, normalizedActor, nowMs);
            auditStore.appendAudit(
                    "CONTROL_RESET", accountId, null, null, null, null, null,
                    RiskControlState.ACTIVE, normalizedReason, normalizedActor, nowMs);
            eventPublisher.publishCommand(new RiskCommandEvent(
                    "cmd-" + UUID.randomUUID().toString().substring(0, 8),
                    accountId,
                    RiskCommandEvent.CMD_RESET_CONTROL,
                    RiskControlState.ACTIVE,
                    normalizedReason,
                    normalizedActor,
                    nowMs));
        } finally {
            lock.unlock();
        }
    }

    public AccountSnapshot getAccountSnapshot(String accountId) {
        ReentrantLock lock = lockFor(accountId);
        lock.lock();
        try {
            AccountLedger ledger = ledgerFor(accountId);
            String controlState = controlStateStore.getControlState(accountId);
            Map<String, BigDecimal> projected = computeProjectedSymbolNotional(ledger, null);
            BigDecimal grossWithPending = BigDecimal.ZERO;
            for (BigDecimal val : projected.values()) {
                grossWithPending = grossWithPending.add(val);
            }
            return new AccountSnapshot(
                    accountId,
                    controlState,
                    ledger.cashBalance,
                    ledger.realizedPnl,
                    new LinkedHashMap<>(ledger.positions),
                    new LinkedHashMap<>(ledger.avgEntryPrices),
                    new ArrayList<>(ledger.pendingOrders.values()),
                    grossWithPending);
        } finally {
            lock.unlock();
        }
    }

    public List<String> getKnownAccountIds() {
        List<String> ids = new ArrayList<>(accountLimitsMap.keySet());
        for (String id : ledgers.keySet()) {
            if (!ids.contains(id)) {
                ids.add(id);
            }
        }
        return ids;
    }

    @Override
    public void close() {
        if (autoFillScheduler != null) {
            autoFillScheduler.shutdownNow();
        }
    }

    private OrderDecision reject(
            String orderId,
            String accountId,
            String symbol,
            String side,
            String orderType,
            BigDecimal qty,
            BigDecimal limitPrice,
            BigDecimal markPrice,
            boolean reduceOnly,
            int httpStatus,
            String reasonCode,
            String reasonDetail,
            long nowMs) {
        SimulatedOrderEvent rejected = new SimulatedOrderEvent(
                orderId, accountId, symbol, side, orderType, qty, limitPrice, markPrice,
                "REJECTED", reasonCode, reduceOnly, nowMs);
        eventPublisher.publishOrder(rejected);
        auditStore.appendAudit(
                "ORDER", accountId, orderId, symbol, side, qty, markPrice,
                "REJECTED", reasonCode + ": " + reasonDetail, "gateway", nowMs);
        return new OrderDecision(false, httpStatus, rejected);
    }

    private static boolean isRiskReducing(
            AccountLedger ledger,
            String symbol,
            BigDecimal currentPos,
            BigDecimal signedQty) {
        if (currentPos.signum() == 0 || signedQty.signum() == currentPos.signum()) {
            return false;
        }
        BigDecimal sameDirPending = BigDecimal.ZERO;
        for (PendingOrder pending : ledger.pendingOrders.values()) {
            if (symbol.equals(pending.symbol())) {
                BigDecimal pendingSigned = "BUY".equals(pending.side()) ? pending.quantity() : pending.quantity().negate();
                if (pendingSigned.signum() != currentPos.signum()) {
                    sameDirPending = sameDirPending.add(pendingSigned.abs());
                }
            }
        }
        return sameDirPending.add(signedQty.abs()).compareTo(currentPos.abs()) <= 0;
    }

    private Map<String, BigDecimal> computeProjectedSymbolNotional(AccountLedger ledger, PendingOrder extraCandidate) {
        Map<String, BigDecimal> buyReserved = new HashMap<>();
        Map<String, BigDecimal> sellReserved = new HashMap<>();
        Map<String, BigDecimal> refPrices = new HashMap<>();

        long nowMs = System.currentTimeMillis();
        for (Map.Entry<String, BigDecimal> entry : ledger.positions.entrySet()) {
            String sym = entry.getKey();
            BigDecimal mark = markPriceProvider.getLatestMark(sym, nowMs)
                    .map(MarkPriceProvider.MarkQuote::price)
                    .orElse(ledger.avgEntryPrices.getOrDefault(sym, lastSeenPrices.getOrDefault(sym, BigDecimal.ZERO)));
            refPrices.put(sym, mark);
        }

        List<PendingOrder> orders = new ArrayList<>(ledger.pendingOrders.values());
        if (extraCandidate != null) {
            orders.add(extraCandidate);
        }
        for (PendingOrder pending : orders) {
            if ("BUY".equals(pending.side())) {
                buyReserved.merge(pending.symbol(), pending.quantity(), BigDecimal::add);
            } else {
                sellReserved.merge(pending.symbol(), pending.quantity(), BigDecimal::add);
            }
            refPrices.putIfAbsent(pending.symbol(), pending.reservedPrice());
            if (extraCandidate != null && pending == extraCandidate) {
                refPrices.put(pending.symbol(), pending.reservedPrice());
            }
        }

        Map<String, BigDecimal> notionals = new HashMap<>();
        for (String sym : refPrices.keySet()) {
            BigDecimal filled = ledger.positions.getOrDefault(sym, BigDecimal.ZERO);
            BigDecimal maxLong = filled.add(buyReserved.getOrDefault(sym, BigDecimal.ZERO)).abs();
            BigDecimal maxShort = filled.subtract(sellReserved.getOrDefault(sym, BigDecimal.ZERO)).abs();
            BigDecimal worstQty = maxLong.max(maxShort);
            notionals.put(sym, worstQty.multiply(refPrices.getOrDefault(sym, BigDecimal.ZERO)));
        }
        return notionals;
    }

    private static void applyWeightedAvgFill(
            AccountLedger ledger,
            String symbol,
            String side,
            BigDecimal qty,
            BigDecimal fillPrice) {
        BigDecimal signedDelta = "BUY".equals(side) ? qty : qty.negate();
        ledger.cashBalance = ledger.cashBalance.subtract(signedDelta.multiply(fillPrice));

        BigDecimal oldQty = ledger.positions.getOrDefault(symbol, BigDecimal.ZERO);
        BigDecimal oldAvg = ledger.avgEntryPrices.getOrDefault(symbol, BigDecimal.ZERO);
        BigDecimal newQty = oldQty.add(signedDelta);

        if (oldQty.signum() == 0 || oldQty.signum() == signedDelta.signum()) {
            BigDecimal absOld = oldQty.abs();
            BigDecimal absAdd = signedDelta.abs();
            BigDecimal weightedAvg = oldQty.signum() == 0
                    ? fillPrice
                    : oldAvg.multiply(absOld).add(fillPrice.multiply(absAdd))
                            .divide(absOld.add(absAdd), SCALE, RoundingMode.HALF_UP);
            ledger.positions.put(symbol, newQty);
            ledger.avgEntryPrices.put(symbol, weightedAvg);
            return;
        }

        BigDecimal closedQty = oldQty.abs().min(signedDelta.abs());
        BigDecimal pnlPerUnit = oldQty.signum() > 0
                ? fillPrice.subtract(oldAvg)
                : oldAvg.subtract(fillPrice);
        ledger.realizedPnl = ledger.realizedPnl.add(closedQty.multiply(pnlPerUnit));

        if (newQty.signum() == 0) {
            ledger.positions.remove(symbol);
            ledger.avgEntryPrices.remove(symbol);
        } else if (newQty.signum() == oldQty.signum()) {
            ledger.positions.put(symbol, newQty);
        } else {
            ledger.positions.put(symbol, newQty);
            ledger.avgEntryPrices.put(symbol, fillPrice);
        }
    }

    private AccountLedger ledgerFor(String accountId) {
        return ledgers.computeIfAbsent(accountId, id -> {
            AccountRiskLimits limits = accountLimitsMap.computeIfAbsent(id, AccountRiskLimits::defaultFor);
            return new AccountLedger(limits);
        });
    }

    private ReentrantLock lockFor(String accountId) {
        return accountLocks.computeIfAbsent(accountId, ignored -> new ReentrantLock());
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
