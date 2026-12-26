package com.crypto.monitor.risk;

import com.crypto.monitor.common.risk.AccountRiskLimits;
import java.math.BigDecimal;
import java.util.Map;

/**
 * Loads per-account limits and persists immutable {@code risk_audit_log} records.
 */
public interface RiskAuditStore {

    Map<String, AccountRiskLimits> loadAccounts() throws Exception;

    void appendAudit(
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
            long eventTime);
}
