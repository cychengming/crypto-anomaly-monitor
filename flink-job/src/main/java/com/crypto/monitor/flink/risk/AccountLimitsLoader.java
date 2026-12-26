package com.crypto.monitor.flink.risk;

import com.crypto.monitor.common.risk.AccountRiskLimits;
import java.io.Serializable;
import java.util.Map;

/**
 * Loads initial per-account risk limits in {@code PortfolioRiskProcessFunction.open()}.
 */
@FunctionalInterface
public interface AccountLimitsLoader extends Serializable {

    Map<String, AccountRiskLimits> loadAccounts() throws Exception;
}
