package com.crypto.monitor.risk;

import java.math.BigDecimal;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Periodic OMS-vs-Flink reconciliation checker comparing {@code risk-gateway} internal positions
 * against Flink's {@code risk:portfolio:<accountId>} state in Redis.
 */
public final class PositionReconciler {

    private static final Logger LOG = LoggerFactory.getLogger(PositionReconciler.class);

    private final PreTradeRiskEngine engine;
    private final ControlStateStore controlStateStore;
    private final MarkPriceProvider markPriceProvider;
    private final RiskAuditStore auditStore;
    private final BigDecimal driftToleranceUsd;

    public PositionReconciler(
            PreTradeRiskEngine engine,
            ControlStateStore controlStateStore,
            MarkPriceProvider markPriceProvider,
            RiskAuditStore auditStore,
            BigDecimal driftToleranceUsd) {
        this.engine = engine;
        this.controlStateStore = controlStateStore;
        this.markPriceProvider = markPriceProvider;
        this.auditStore = auditStore;
        this.driftToleranceUsd = driftToleranceUsd;
    }

    public int reconcileAll() {
        long nowMs = System.currentTimeMillis();
        int driftCount = 0;
        for (String accountId : engine.getKnownAccountIds()) {
            PreTradeRiskEngine.AccountSnapshot omsSnapshot = engine.getAccountSnapshot(accountId);
            if (!omsSnapshot.pendingOrders().isEmpty()) {
                // Skip transient in-flight windows until fills settle cleanly.
                continue;
            }

            Map<String, String> flinkPortfolio = controlStateStore.getPortfolioSnapshot(accountId);
            if (flinkPortfolio == null || flinkPortfolio.isEmpty()) {
                continue;
            }
            String flinkGrossRaw = flinkPortfolio.get("gross_exposure");
            if (flinkGrossRaw == null || flinkGrossRaw.isBlank()) {
                continue;
            }

            BigDecimal flinkGross = new BigDecimal(flinkGrossRaw);
            BigDecimal omsGross = BigDecimal.ZERO;
            boolean missingQuote = false;
            for (Map.Entry<String, BigDecimal> entry : omsSnapshot.positions().entrySet()) {
                if (entry.getValue().signum() == 0) {
                    continue;
                }
                BigDecimal mark = markPriceProvider.getLatestMark(entry.getKey(), nowMs)
                        .map(MarkPriceProvider.MarkQuote::price)
                        .orElse(null);
                if (mark == null) {
                    missingQuote = true;
                    break;
                }
                omsGross = omsGross.add(entry.getValue().abs().multiply(mark));
            }
            if (missingQuote) {
                continue;
            }

            BigDecimal drift = omsGross.subtract(flinkGross).abs();
            // Relative/tolerance guard to account for minor mark-price timing delta
            BigDecimal effectiveTolerance = driftToleranceUsd.max(omsGross.multiply(new BigDecimal("0.01")));
            if (drift.compareTo(effectiveTolerance) > 0) {
                driftCount++;
                String detail = "OMS gross=" + omsGross.toPlainString()
                        + " vs Flink gross=" + flinkGross.toPlainString()
                        + " (drift=" + drift.toPlainString() + ")";
                LOG.warn("Reconciliation drift detected for account={}: {}", accountId, detail);
                auditStore.appendAudit(
                        "RECONCILIATION",
                        accountId,
                        null,
                        null,
                        null,
                        null,
                        null,
                        "RECONCILIATION_DRIFT",
                        detail,
                        "reconciler",
                        nowMs);
            }
        }
        return driftCount;
    }
}
