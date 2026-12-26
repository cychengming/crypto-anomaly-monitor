package com.crypto.monitor.risk;

import com.crypto.monitor.common.risk.RiskCommandEvent;
import com.crypto.monitor.common.risk.SimulatedFillEvent;
import com.crypto.monitor.common.risk.SimulatedOrderEvent;

/**
 * Publishes simulated orders, fills, and control commands.
 */
public interface RiskEventPublisher extends AutoCloseable {

    void publishOrder(SimulatedOrderEvent order);

    void publishFill(SimulatedFillEvent fill);

    void publishCommand(RiskCommandEvent command);

    @Override
    default void close() {
    }
}
