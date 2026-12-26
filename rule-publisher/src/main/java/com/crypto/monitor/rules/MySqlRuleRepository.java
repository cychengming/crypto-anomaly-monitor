package com.crypto.monitor.rules;

import com.crypto.monitor.common.model.RuleDefinition;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Reads versioned anomaly rule definitions from MySQL {@code rules}.
 */
public final class MySqlRuleRepository implements RuleRepository {

    private static final String SELECT_ALL_SQL = """
            SELECT rule_key, symbol, rule_name, rule_version, enabled, threshold_value, cooldown_ms,
                   FLOOR(UNIX_TIMESTAMP(updated_at) * 1000) AS updated_at_ms
            FROM rules
            ORDER BY rule_key ASC
            """;

    private final String jdbcUrl;
    private final String username;
    private final String password;

    public MySqlRuleRepository(String jdbcUrl, String username, String password) {
        this.jdbcUrl = Objects.requireNonNull(jdbcUrl, "jdbcUrl");
        this.username = Objects.requireNonNull(username, "username");
        this.password = Objects.requireNonNull(password, "password");
    }

    @Override
    public List<RuleDefinition> loadAllRules() throws SQLException {
        List<RuleDefinition> rules = new ArrayList<>();
        try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password);
             PreparedStatement stmt = conn.prepareStatement(SELECT_ALL_SQL);
             ResultSet rs = stmt.executeQuery()) {
            while (rs.next()) {
                rules.add(new RuleDefinition(
                        rs.getString("rule_key"),
                        rs.getString("symbol"),
                        rs.getString("rule_name"),
                        rs.getInt("rule_version"),
                        rs.getBoolean("enabled"),
                        rs.getBigDecimal("threshold_value"),
                        rs.getLong("cooldown_ms"),
                        rs.getLong("updated_at_ms")));
            }
        }
        return rules;
    }
}
