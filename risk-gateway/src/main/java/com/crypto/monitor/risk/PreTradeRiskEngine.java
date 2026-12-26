package com.crypto.monitor.risk;

import com.crypto.monitor.common.risk.AccountRiskLimits;
import com.crypto.monitor.common.risk.RiskCommandEvent;
import com.crypto.monitor.common.risk.RiskControlState;
import com.crypto.monitor.common.risk.SimulatedFillEvent;
import com.crypto.monitor.common.risk.SimulatedOrderEvent;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Loop 1 Pre-Trade Risk Gateway engine.
 * Delegates atomic exposure reservation & OMS state transitions to {@link OmsStateStore}
 * ({@link InMemoryOmsStateStore} or HA stateless {@link RedisLuaOmsStateStore}) and keeps
 * Kafka publishing and MySQL audit writes strictly outside any account lock.
 */
public final class PreTradeRiskEngine implements AutoCloseable {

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

    private final ControlStateStore controlStateStore;
    private final RiskAuditStore auditStore;
    private final RiskEventPublisher eventPublisher;
    private final OmsStateStore omsStateStore;
    private final long autoFillDelayMs;
    private final ConcurrentHashMap<String, AccountRiskLimits> accountLimitsMap = new ConcurrentHashMap<>();
    private final ScheduledExecutorService autoFillScheduler;

    public PreTradeRiskEngine(
            Map<String, AccountRiskLimits> initialAccounts,
            MarkPriceProvider markPriceProvider,
            ControlStateStore controlStateStore,
            RiskAuditStore auditStore,
            RiskEventPublisher eventPublisher,
            long autoFillDelayMs) {
        this(
                initialAccounts,
                controlStateStore,
                auditStore,
                eventPublisher,
                new InMemoryOmsStateStore(initialAccounts, markPriceProvider, controlStateStore),
                autoFillDelayMs);
    }

    public PreTradeRiskEngine(
            Map<String, AccountRiskLimits> initialAccounts,
            ControlStateStore controlStateStore,
            RiskAuditStore auditStore,
            RiskEventPublisher eventPublisher,
            OmsStateStore omsStateStore,
            long autoFillDelayMs) {
        if (initialAccounts != null) {
            this.accountLimitsMap.putAll(initialAccounts);
        }
        this.controlStateStore = controlStateStore;
        this.auditStore = auditStore;
        this.eventPublisher = eventPublisher;
        this.omsStateStore = omsStateStore;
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
            return emitRejected(orderId, req != null ? req.accountId() : "UNKNOWN",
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
            return emitRejected(orderId, accountId, symbol, side, orderType, qty, req.limitPrice(), null,
                    req.reduceOnly(), 400, "INVALID_ORDER_PARAMS", "Invalid side, orderType, or quantity", nowMs);
        }
        if ("LIMIT".equals(orderType) && (req.limitPrice() == null || req.limitPrice().signum() <= 0)) {
            return emitRejected(orderId, accountId, symbol, side, orderType, qty, req.limitPrice(), null,
                    req.reduceOnly(), 400, "INVALID_LIMIT_PRICE", "LIMIT order requires positive limitPrice", nowMs);
        }

        AccountRiskLimits limits = limitsFor(accountId);
        OmsStateStore.ReserveResult res = omsStateStore.reserveOrder(orderId, req, limits, nowMs);
        if (!res.accepted()) {
            return emitRejected(orderId, accountId, symbol, side, orderType, qty, req.limitPrice(),
                    res.evalPrice(), res.reducing(), res.httpStatus(), res.reasonCode(), res.reasonDetail(), nowMs);
        }

        // Slow I/O (Kafka + non-blocking async MySQL audit) executes strictly outside OMS locks.
        SimulatedOrderEvent orderEvent = new SimulatedOrderEvent(
                orderId, accountId, symbol, side, orderType, qty, req.limitPrice(), res.evalPrice(),
                "PENDING", null, res.reducing(), nowMs);
        eventPublisher.publishOrder(orderEvent);
        auditStore.appendAudit(
                "ORDER", accountId, orderId, symbol, side, qty, res.evalPrice(),
                "APPROVED", "OK", "gateway", nowMs);

        if (autoFillScheduler != null) {
            autoFillScheduler.schedule(() -> {
                try {
                    fillOrder(orderId, null);
                } catch (Exception ignored) {
                    // Safe best-effort scheduled fill; order may have been filled or canceled by another pod.
                }
            }, autoFillDelayMs, TimeUnit.MILLISECONDS);
        }

        return new OrderDecision(true, res.httpStatus(), orderEvent);
    }

    public Optional<SimulatedFillEvent> fillOrder(String orderId, BigDecimal overrideFillPrice) {
        long nowMs = System.currentTimeMillis();
        Optional<OmsStateStore.FilledOrderResult> filledOpt = omsStateStore.fillOrder(orderId, overrideFillPrice, nowMs);
        if (filledOpt.isEmpty()) {
            return Optional.empty();
        }
        OmsStateStore.FilledOrderResult filled = filledOpt.get();
        PendingOrder pending = filled.pending();
        SimulatedFillEvent fill = new SimulatedFillEvent(
                "exec-" + UUID.randomUUID().toString().substring(0, 8),
                pending.orderId(),
                filled.accountId(),
                pending.symbol(),
                pending.side(),
                pending.quantity(),
                filled.fillPrice(),
                BigDecimal.ZERO,
                nowMs);
        eventPublisher.publishFill(fill);
        return Optional.of(fill);
    }

    public boolean cancelOrder(String orderId, String reason, String actor) {
        Optional<OmsStateStore.CanceledOrderResult> canceledOpt = omsStateStore.cancelOrder(orderId);
        if (canceledOpt.isEmpty()) {
            return false;
        }
        OmsStateStore.CanceledOrderResult canceled = canceledOpt.get();
        PendingOrder removed = canceled.pending();
        long nowMs = System.currentTimeMillis();
        eventPublisher.publishOrder(new SimulatedOrderEvent(
                removed.orderId(),
                canceled.accountId(),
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
                "ORDER_CANCEL", canceled.accountId(), removed.orderId(), removed.symbol(), removed.side(),
                removed.quantity(), removed.reservedPrice(), "CANCELED", reason, actor, nowMs);
        return true;
    }

    public int cancelAllPendingOrders(String accountId, String reason, String actor) {
        if (isBlank(accountId)) {
            return 0;
        }
        List<PendingOrder> canceled = omsStateStore.cancelAllPendingOrders(accountId.trim());
        if (canceled.isEmpty()) {
            return 0;
        }
        long nowMs = System.currentTimeMillis();
        for (PendingOrder removed : canceled) {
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
        return canceled.size();
    }

    public void resetControlState(String accountId, String actor, String reason) {
        long nowMs = System.currentTimeMillis();
        String normalizedActor = isBlank(actor) ? "operator" : actor.trim();
        String normalizedReason = isBlank(reason) ? "Manual operator reset" : reason.trim();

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
    }

    public AccountSnapshot getAccountSnapshot(String accountId) {
        AccountRiskLimits limits = limitsFor(accountId);
        String controlState = controlStateStore.getControlState(accountId);
        return omsStateStore.getAccountSnapshot(accountId, limits, controlState, System.currentTimeMillis());
    }

    public List<String> getKnownAccountIds() {
        List<String> ids = new ArrayList<>(accountLimitsMap.keySet());
        for (String id : omsStateStore.getKnownAccountIds()) {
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

    private OrderDecision emitRejected(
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

    private AccountRiskLimits limitsFor(String accountId) {
        return accountLimitsMap.computeIfAbsent(accountId, AccountRiskLimits::defaultFor);
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
