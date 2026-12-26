package com.crypto.monitor.risk;

import com.crypto.monitor.common.risk.AccountRiskLimits;
import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Atomic per-account OMS ledger & pre-trade reservation store abstraction.
 * Supports single-shard low-latency in-memory locking ({@link InMemoryOmsStateStore}) and
 * stateless Active-Active multi-pod HA via atomic Redis Lua scripts ({@link RedisLuaOmsStateStore}).
 */
public interface OmsStateStore {

    record ReserveResult(
            boolean accepted,
            int httpStatus,
            String reasonCode,
            String reasonDetail,
            BigDecimal evalPrice,
            boolean reducing) {
    }

    record FilledOrderResult(
            String accountId,
            PreTradeRiskEngine.PendingOrder pending,
            BigDecimal fillPrice) {
    }

    record CanceledOrderResult(
            String accountId,
            PreTradeRiskEngine.PendingOrder pending) {
    }

    ReserveResult reserveOrder(
            String orderId,
            PreTradeRiskEngine.OrderRequest request,
            AccountRiskLimits limits,
            long nowMs);

    Optional<FilledOrderResult> fillOrder(String orderId, BigDecimal overrideFillPrice, long nowMs);

    Optional<CanceledOrderResult> cancelOrder(String orderId);

    List<PreTradeRiskEngine.PendingOrder> cancelAllPendingOrders(String accountId);

    PreTradeRiskEngine.AccountSnapshot getAccountSnapshot(
            String accountId,
            AccountRiskLimits limits,
            String controlState,
            long nowMs);

    Set<String> getKnownAccountIds();
}
