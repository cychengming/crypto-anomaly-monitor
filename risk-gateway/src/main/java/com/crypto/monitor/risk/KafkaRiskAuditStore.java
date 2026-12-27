package com.crypto.monitor.risk;

import com.crypto.monitor.common.risk.AccountRiskLimits;
import com.crypto.monitor.common.risk.RiskAuditEvent;
import java.math.BigDecimal;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Durable Kafka-backed {@link RiskAuditStore} that decouples pre-trade hot-path audit emission
 * from MySQL availability (Flink {@code PortfolioRiskJob} persists {@code risk-audit} -> MySQL idempotently).
 */
public final class KafkaRiskAuditStore implements RiskAuditStore {

    private final RiskAuditStore accountLoader;
    private final RiskEventPublisher eventPublisher;

    public KafkaRiskAuditStore(RiskAuditStore accountLoader, RiskEventPublisher eventPublisher) {
        this.accountLoader = Objects.requireNonNull(accountLoader, "accountLoader");
        this.eventPublisher = Objects.requireNonNull(eventPublisher, "eventPublisher");
    }

    @Override
    public Map<String, AccountRiskLimits> loadAccounts() throws Exception {
        return accountLoader.loadAccounts();
    }

    @Override
    public void appendAudit(
            String auditType,
            String accountId,
            String orderId,
            String symbol,
            String side,
            BigDecimal quantity,
            BigDecimal markPrice,
            String decision,
            String reason,
            String actor,
            long eventTime) {
        RiskAuditEvent event = new RiskAuditEvent(
                "aud-" + UUID.randomUUID().toString(),
                auditType,
                accountId,
                orderId,
                symbol,
                side,
                quantity,
                markPrice,
                decision,
                reason,
                actor != null ? actor : "gateway",
                eventTime);
        eventPublisher.publishAudit(event);
    }
}
