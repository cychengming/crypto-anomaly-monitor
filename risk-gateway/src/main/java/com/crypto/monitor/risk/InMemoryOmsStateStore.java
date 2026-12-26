package com.crypto.monitor.risk;

import com.crypto.monitor.common.risk.AccountRiskLimits;
import com.crypto.monitor.common.risk.RiskControlState;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Single-JVM per-account locked {@link OmsStateStore}.
 * Keeps critical sections purely in-memory with zero DB/Kafka I/O inside any account lock.
 */
public final class InMemoryOmsStateStore implements OmsStateStore {

    private static final int SCALE = 8;

    private static final class AccountLedger {
        private final AccountRiskLimits limits;
        private BigDecimal cashBalance;
        private BigDecimal realizedPnl = BigDecimal.ZERO;
        private final Map<String, BigDecimal> positions = new LinkedHashMap<>();
        private final Map<String, BigDecimal> avgEntryPrices = new LinkedHashMap<>();
        private final Map<String, PreTradeRiskEngine.PendingOrder> pendingOrders = new LinkedHashMap<>();
        private final Deque<Long> recentOrderTimes = new ArrayDeque<>();

        private AccountLedger(AccountRiskLimits limits) {
            this.limits = limits;
            this.cashBalance = limits.getInitialEquity();
        }
    }

    private final MarkPriceProvider markPriceProvider;
    private final ControlStateStore controlStateStore;
    private final ConcurrentHashMap<String, AccountRiskLimits> accountLimitsMap = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AccountLedger> ledgers = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ReentrantLock> accountLocks = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, String> orderToAccount = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, BigDecimal> lastSeenPrices = new ConcurrentHashMap<>();

    public InMemoryOmsStateStore(
            Map<String, AccountRiskLimits> initialAccounts,
            MarkPriceProvider markPriceProvider,
            ControlStateStore controlStateStore) {
        if (initialAccounts != null) {
            this.accountLimitsMap.putAll(initialAccounts);
        }
        this.markPriceProvider = markPriceProvider;
        this.controlStateStore = controlStateStore;
    }

    @Override
    public ReserveResult reserveOrder(
            String orderId,
            PreTradeRiskEngine.OrderRequest req,
            AccountRiskLimits resolvedLimits,
            long nowMs) {
        String accountId = req.accountId().trim();
        String symbol = req.symbol().trim().toUpperCase(Locale.ROOT);
        String side = req.side().trim().toUpperCase(Locale.ROOT);
        String orderType = (req.orderType() == null || req.orderType().isBlank())
                ? "MARKET"
                : req.orderType().trim().toUpperCase(Locale.ROOT);
        BigDecimal qty = req.quantity();

        ReentrantLock lock = lockFor(accountId);
        lock.lock();
        try {
            AccountLedger ledger = ledgerFor(accountId, resolvedLimits);
            AccountRiskLimits limits = ledger.limits;

            while (!ledger.recentOrderTimes.isEmpty() && (nowMs - ledger.recentOrderTimes.peekFirst()) >= 1_000L) {
                ledger.recentOrderTimes.pollFirst();
            }
            if (ledger.recentOrderTimes.size() >= limits.getMaxOrdersPerSec()) {
                return new ReserveResult(false, 429, "ORDER_RATE_LIMIT",
                        "Exceeded max_orders_per_sec=" + limits.getMaxOrdersPerSec(), null, false);
            }
            ledger.recentOrderTimes.addLast(nowMs);

            String controlState = controlStateStore.getControlState(accountId);
            if (RiskControlState.HALTED.equals(controlState)) {
                return new ReserveResult(false, 423, "ACCOUNT_HALTED",
                        "Account control_state is HALTED", null, false);
            }

            BigDecimal currentPos = ledger.positions.getOrDefault(symbol, BigDecimal.ZERO);
            BigDecimal signedQty = "BUY".equals(side) ? qty : qty.negate();
            boolean reducing = isRiskReducing(ledger, symbol, currentPos, signedQty);

            if ((RiskControlState.REDUCE_ONLY.equals(controlState) || req.reduceOnly()) && !reducing) {
                return new ReserveResult(false, 422, "REDUCE_ONLY_ACTIVE",
                        "Order increases exposure while control_state=" + controlState, null, false);
            }

            Optional<MarkPriceProvider.MarkQuote> markOpt = markPriceProvider.getLatestMark(symbol, nowMs);
            MarkPriceProvider.MarkQuote quote = markOpt.orElse(null);
            if (quote != null && quote.price() != null && quote.price().signum() > 0) {
                lastSeenPrices.put(symbol, quote.price());
            }

            if (quote == null || quote.stale()) {
                if (!reducing) {
                    return new ReserveResult(false, 503, "STALE_MARK_PRICE",
                            "Missing or expired Redis mark price; failing closed",
                            quote != null ? quote.price() : null, false);
                }
            }

            BigDecimal evalPrice = quote != null ? quote.price()
                    : (req.limitPrice() != null ? req.limitPrice() : lastSeenPrices.getOrDefault(symbol, BigDecimal.ONE));

            if ("LIMIT".equals(orderType) && quote != null && quote.price().signum() > 0) {
                BigDecimal deviation = req.limitPrice().subtract(quote.price()).abs()
                        .divide(quote.price(), SCALE, RoundingMode.HALF_UP);
                if (deviation.compareTo(limits.getPriceCollarPct()) > 0) {
                    return new ReserveResult(false, 422, "PRICE_COLLAR_BREACH",
                            "Limit price deviates " + deviation + " > collar " + limits.getPriceCollarPct(),
                            quote.price(), reducing);
                }
            }

            BigDecimal orderNotional = qty.multiply(evalPrice);
            if (!reducing && qty.compareTo(limits.getMaxOrderQty()) > 0) {
                return new ReserveResult(false, 422, "MAX_ORDER_QTY_EXCEEDED",
                        "Order qty " + qty + " > max_order_qty " + limits.getMaxOrderQty(),
                        evalPrice, false);
            }
            if (!reducing && orderNotional.compareTo(limits.getMaxOrderNotional()) > 0) {
                return new ReserveResult(false, 422, "MAX_ORDER_NOTIONAL_EXCEEDED",
                        "Order notional " + orderNotional + " > max_order_notional " + limits.getMaxOrderNotional(),
                        evalPrice, false);
            }

            if (!reducing) {
                PreTradeRiskEngine.PendingOrder candidate = new PreTradeRiskEngine.PendingOrder(
                        orderId, accountId, symbol, side, orderType, qty, req.limitPrice(), evalPrice, nowMs);
                Map<String, BigDecimal> worstSymbolNotional = computeProjectedSymbolNotional(ledger, candidate);
                BigDecimal projectedSymbol = worstSymbolNotional.getOrDefault(symbol, BigDecimal.ZERO);
                if (projectedSymbol.compareTo(limits.getMaxSymbolNotional()) > 0) {
                    return new ReserveResult(false, 422, "SYMBOL_EXPOSURE_EXCEEDED",
                            "Projected " + symbol + " exposure " + projectedSymbol + " > " + limits.getMaxSymbolNotional(),
                            evalPrice, false);
                }

                BigDecimal projectedGross = BigDecimal.ZERO;
                for (BigDecimal val : worstSymbolNotional.values()) {
                    projectedGross = projectedGross.add(val);
                }
                if (projectedGross.compareTo(limits.getMaxGrossNotional()) > 0) {
                    return new ReserveResult(false, 422, "GROSS_EXPOSURE_EXCEEDED",
                            "Projected gross exposure " + projectedGross + " > " + limits.getMaxGrossNotional(),
                            evalPrice, false);
                }

                BigDecimal maxLeveragedGross = limits.getInitialEquity().multiply(limits.getMaxLeverage());
                if (projectedGross.compareTo(maxLeveragedGross) > 0) {
                    return new ReserveResult(false, 422, "MAX_LEVERAGE_EXCEEDED",
                            "Projected gross " + projectedGross + " > equity*maxLeverage " + maxLeveragedGross,
                            evalPrice, false);
                }
            }

            PreTradeRiskEngine.PendingOrder pending = new PreTradeRiskEngine.PendingOrder(
                    orderId, accountId, symbol, side, orderType, qty, req.limitPrice(), evalPrice, nowMs);
            ledger.pendingOrders.put(orderId, pending);
            orderToAccount.put(orderId, accountId);
            return new ReserveResult(true, 201, "OK", "OK", evalPrice, reducing);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public Optional<FilledOrderResult> fillOrder(String orderId, BigDecimal overrideFillPrice, long nowMs) {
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
            PreTradeRiskEngine.PendingOrder pending = ledger.pendingOrders.remove(orderId);
            if (pending == null) {
                return Optional.empty();
            }
            orderToAccount.remove(orderId);

            BigDecimal fillPrice = overrideFillPrice != null && overrideFillPrice.signum() > 0
                    ? overrideFillPrice
                    : markPriceProvider.getLatestMark(pending.symbol(), nowMs)
                            .map(MarkPriceProvider.MarkQuote::price)
                            .orElse(pending.reservedPrice());

            applyWeightedAvgFill(ledger, pending.symbol(), pending.side(), pending.quantity(), fillPrice);
            return Optional.of(new FilledOrderResult(accountId, pending, fillPrice));
        } finally {
            lock.unlock();
        }
    }

    @Override
    public Optional<CanceledOrderResult> cancelOrder(String orderId) {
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
            PreTradeRiskEngine.PendingOrder removed = ledger.pendingOrders.remove(orderId);
            if (removed == null) {
                return Optional.empty();
            }
            orderToAccount.remove(orderId);
            return Optional.of(new CanceledOrderResult(accountId, removed));
        } finally {
            lock.unlock();
        }
    }

    @Override
    public List<PreTradeRiskEngine.PendingOrder> cancelAllPendingOrders(String accountId) {
        ReentrantLock lock = lockFor(accountId);
        lock.lock();
        try {
            AccountLedger ledger = ledgers.get(accountId);
            if (ledger == null || ledger.pendingOrders.isEmpty()) {
                return List.of();
            }
            List<PreTradeRiskEngine.PendingOrder> removed = new ArrayList<>(ledger.pendingOrders.values());
            ledger.pendingOrders.clear();
            for (PreTradeRiskEngine.PendingOrder pending : removed) {
                orderToAccount.remove(pending.orderId());
            }
            return removed;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public PreTradeRiskEngine.AccountSnapshot getAccountSnapshot(
            String accountId,
            AccountRiskLimits resolvedLimits,
            String controlState,
            long nowMs) {
        ReentrantLock lock = lockFor(accountId);
        lock.lock();
        try {
            AccountLedger ledger = ledgerFor(accountId, resolvedLimits);
            Map<String, BigDecimal> projected = computeProjectedSymbolNotional(ledger, null);
            BigDecimal grossWithPending = BigDecimal.ZERO;
            for (BigDecimal val : projected.values()) {
                grossWithPending = grossWithPending.add(val);
            }
            return new PreTradeRiskEngine.AccountSnapshot(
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

    @Override
    public Set<String> getKnownAccountIds() {
        Set<String> ids = new LinkedHashSet<>(accountLimitsMap.keySet());
        ids.addAll(ledgers.keySet());
        return ids;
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
        for (PreTradeRiskEngine.PendingOrder pending : ledger.pendingOrders.values()) {
            if (symbol.equals(pending.symbol())) {
                BigDecimal pendingSigned = "BUY".equals(pending.side()) ? pending.quantity() : pending.quantity().negate();
                if (pendingSigned.signum() != currentPos.signum()) {
                    sameDirPending = sameDirPending.add(pendingSigned.abs());
                }
            }
        }
        return sameDirPending.add(signedQty.abs()).compareTo(currentPos.abs()) <= 0;
    }

    private Map<String, BigDecimal> computeProjectedSymbolNotional(
            AccountLedger ledger,
            PreTradeRiskEngine.PendingOrder extraCandidate) {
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

        List<PreTradeRiskEngine.PendingOrder> orders = new ArrayList<>(ledger.pendingOrders.values());
        if (extraCandidate != null) {
            orders.add(extraCandidate);
        }
        for (PreTradeRiskEngine.PendingOrder pending : orders) {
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

    private AccountLedger ledgerFor(String accountId, AccountRiskLimits resolvedLimits) {
        return ledgers.computeIfAbsent(accountId, id -> {
            AccountRiskLimits limits = accountLimitsMap.computeIfAbsent(
                    id, ignored -> resolvedLimits != null ? resolvedLimits : AccountRiskLimits.defaultFor(id));
            return new AccountLedger(limits);
        });
    }

    private ReentrantLock lockFor(String accountId) {
        return accountLocks.computeIfAbsent(accountId, ignored -> new ReentrantLock());
    }
}
