package com.crypto.monitor.risk;

import com.crypto.monitor.common.risk.RiskAuditEvent;
import com.crypto.monitor.common.risk.RiskCommandEvent;
import com.crypto.monitor.common.risk.SimulatedFillEvent;
import com.crypto.monitor.common.risk.SimulatedOrderEvent;

/**
 * Publishes simulated orders, fills, control commands, and audit log events.
 */
public interface RiskEventPublisher extends AutoCloseable {

    void publishOrder(SimulatedOrderEvent order);

    void publishFill(SimulatedFillEvent fill);

    void publishCommand(RiskCommandEvent command);

    default void publishAudit(RiskAuditEvent audit) {
        // Optional hook for audit-capable publishers
    }

    @Override
    default void close() {
    }
}
