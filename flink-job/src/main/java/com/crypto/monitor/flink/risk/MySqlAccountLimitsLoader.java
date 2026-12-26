package com.crypto.monitor.flink.risk;

import com.crypto.monitor.common.risk.AccountRiskLimits;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Loads simulated account risk limits from MySQL {@code risk_accounts} in {@code open()},
 * falling back cleanly to defaults if MySQL is disabled or unavailable at startup.
 */
public final class MySqlAccountLimitsLoader implements AccountLimitsLoader {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(MySqlAccountLimitsLoader.class);

    private static final String SELECT_ACCOUNTS_SQL = """
            SELECT account_id, initial_equity, max_order_qty, max_order_notional, max_symbol_notional,
                   max_gross_notional, max_leverage, price_collar_pct, max_orders_per_sec,
                   warn_drawdown_pct, reduce_only_drawdown_pct, halt_drawdown_pct, maintenance_margin_rate
            FROM risk_accounts
            ORDER BY account_id ASC
            """;

    private final boolean mysqlEnabled;
    private final String mysqlUrl;
    private final String mysqlUser;
    private final String mysqlPassword;
    private final AccountRiskLimits[] defaults;

    public MySqlAccountLimitsLoader(
            boolean mysqlEnabled,
            String mysqlUrl,
            String mysqlUser,
            String mysqlPassword,
            Map<String, AccountRiskLimits> defaults) {
        this.mysqlEnabled = mysqlEnabled;
        this.mysqlUrl = mysqlUrl;
        this.mysqlUser = mysqlUser;
        this.mysqlPassword = mysqlPassword;
        this.defaults = (defaults == null || defaults.isEmpty())
                ? new AccountRiskLimits[0]
                : defaults.values().toArray(AccountRiskLimits[]::new);
    }

    @Override
    public Map<String, AccountRiskLimits> loadAccounts() {
        Map<String, AccountRiskLimits> resolved = new LinkedHashMap<>();
        for (AccountRiskLimits a : defaults) {
            if (a != null && a.getAccountId() != null) {
                resolved.put(a.getAccountId(), a);
            }
        }
        if (!mysqlEnabled || mysqlUrl == null || mysqlUrl.isBlank()) {
            return resolved;
        }

        Properties props = new Properties();
        if (mysqlUser != null) {
            props.setProperty("user", mysqlUser);
        }
        if (mysqlPassword != null) {
            props.setProperty("password", mysqlPassword);
        }
        props.setProperty("connectTimeout", "3000");
        props.setProperty("socketTimeout", "3000");

        try (Connection conn = DriverManager.getConnection(mysqlUrl, props);
             PreparedStatement stmt = conn.prepareStatement(SELECT_ACCOUNTS_SQL);
             ResultSet rs = stmt.executeQuery()) {
            int loaded = 0;
            while (rs.next()) {
                AccountRiskLimits limits = new AccountRiskLimits(
                        rs.getString("account_id"),
                        rs.getBigDecimal("initial_equity"),
                        rs.getBigDecimal("max_order_qty"),
                        rs.getBigDecimal("max_order_notional"),
                        rs.getBigDecimal("max_symbol_notional"),
                        rs.getBigDecimal("max_gross_notional"),
                        rs.getBigDecimal("max_leverage"),
                        rs.getBigDecimal("price_collar_pct"),
                        rs.getInt("max_orders_per_sec"),
                        rs.getBigDecimal("warn_drawdown_pct"),
                        rs.getBigDecimal("reduce_only_drawdown_pct"),
                        rs.getBigDecimal("halt_drawdown_pct"),
                        rs.getBigDecimal("maintenance_margin_rate"));
                resolved.put(limits.getAccountId(), limits);
                loaded++;
            }
            LOG.info("Loaded {} simulated risk account limit(s) from MySQL", loaded);
        } catch (Exception e) {
            LOG.warn("Could not load risk_accounts from MySQL ({}); using defaults", e.getMessage());
        }
        return resolved;
    }
}
