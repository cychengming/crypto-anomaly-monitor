package com.crypto.monitor.flink.risk;

import com.crypto.monitor.common.risk.AccountRiskLimits;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Serializable static {@link AccountLimitsLoader} backed by an array (Java 21 ClosureCleaner-safe).
 */
public final class StaticAccountLimitsLoader implements AccountLimitsLoader {

    private static final long serialVersionUID = 1L;
    private final AccountRiskLimits[] accounts;

    public StaticAccountLimitsLoader(Map<String, AccountRiskLimits> accounts) {
        this.accounts = (accounts == null || accounts.isEmpty())
                ? new AccountRiskLimits[0]
                : accounts.values().toArray(AccountRiskLimits[]::new);
    }

    @Override
    public Map<String, AccountRiskLimits> loadAccounts() {
        Map<String, AccountRiskLimits> copy = new LinkedHashMap<>();
        for (AccountRiskLimits a : accounts) {
            if (a != null && a.getAccountId() != null) {
                copy.put(a.getAccountId(), a);
            }
        }
        return copy;
    }
}
