package com.crypto.monitor.risk;

import com.crypto.monitor.common.risk.AccountRiskLimits;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * MySQL-backed repository for {@code risk_accounts} and append-only {@code risk_audit_log}.
 */
public final class MySqlRiskAuditStore implements RiskAuditStore {

    private static final Logger LOG = LoggerFactory.getLogger(MySqlRiskAuditStore.class);

    private static final String SELECT_ACCOUNTS_SQL = """
            SELECT account_id, initial_equity, max_order_qty, max_order_notional, max_symbol_notional,
                   max_gross_notional, max_leverage, price_collar_pct, max_orders_per_sec,
                   warn_drawdown_pct, reduce_only_drawdown_pct, halt_drawdown_pct, maintenance_margin_rate
            FROM risk_accounts
            ORDER BY account_id ASC
            """;

    private static final String INSERT_AUDIT_SQL = """
            INSERT INTO risk_audit_log (
                audit_type, account_id, order_id, symbol, side, quantity, mark_price,
                decision, reason, actor, event_time
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    private final String jdbcUrl;
    private final String username;
    private final String password;

    public MySqlRiskAuditStore(String jdbcUrl, String username, String password) {
        this.jdbcUrl = Objects.requireNonNull(jdbcUrl, "jdbcUrl");
        this.username = Objects.requireNonNull(username, "username");
        this.password = Objects.requireNonNull(password, "password");
    }

    @Override
    public Map<String, AccountRiskLimits> loadAccounts() throws SQLException {
        Map<String, AccountRiskLimits> accounts = new LinkedHashMap<>();
        try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password);
             PreparedStatement stmt = conn.prepareStatement(SELECT_ACCOUNTS_SQL);
             ResultSet rs = stmt.executeQuery()) {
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
                accounts.put(limits.getAccountId(), limits);
            }
        }
        return accounts;
    }

    @Override
    public synchronized void appendAudit(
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
        try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password);
             PreparedStatement stmt = conn.prepareStatement(INSERT_AUDIT_SQL)) {
            stmt.setString(1, auditType);
            stmt.setString(2, accountId);
            setNullableString(stmt, 3, orderId);
            setNullableString(stmt, 4, symbol);
            setNullableString(stmt, 5, side);
            setNullableDecimal(stmt, 6, quantity);
            setNullableDecimal(stmt, 7, markPrice);
            stmt.setString(8, decision);
            stmt.setString(9, truncate(reason, 255));
            stmt.setString(10, actor != null ? actor : "system");
            stmt.setLong(11, eventTime);
            stmt.executeUpdate();
        } catch (Exception e) {
            LOG.warn("Failed to write risk_audit_log entry for account={}: {}", accountId, e.getMessage());
        }
    }

    private static void setNullableString(PreparedStatement stmt, int idx, String value) throws SQLException {
        if (value == null) {
            stmt.setNull(idx, Types.VARCHAR);
        } else {
            stmt.setString(idx, value);
        }
    }

    private static void setNullableDecimal(PreparedStatement stmt, int idx, BigDecimal value) throws SQLException {
        if (value == null) {
            stmt.setNull(idx, Types.DECIMAL);
        } else {
            stmt.setBigDecimal(idx, value);
        }
    }

    private static String truncate(String s, int maxLen) {
        if (s == null) {
            return "";
        }
        return s.length() <= maxLen ? s : s.substring(0, maxLen);
    }
}
