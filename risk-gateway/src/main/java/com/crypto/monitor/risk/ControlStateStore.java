package com.crypto.monitor.risk;

import java.util.Map;

/**
 * Reads and updates account kill-switch control state ({@code ACTIVE}, {@code REDUCE_ONLY}, {@code HALTED})
 * and fetches Flink's latest portfolio summary for OMS reconciliation.
 */
public interface ControlStateStore {

    String getControlState(String accountId);

    void latchControlState(String accountId, String targetState, String reason, long eventTime);

    void forceResetControlState(String accountId, String reason, String actor, long eventTime);

    Map<String, String> getPortfolioSnapshot(String accountId);
}
