package com.crypto.monitor.flink.rules;

import com.crypto.monitor.common.model.RuleDefinition;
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
 * Loads initial versioned rules from MySQL inside {@code KeyedBroadcastProcessFunction.open()}
 * as a cold-start fallback before live Kafka {@code rule-changes} broadcast messages arrive.
 */
public final class MySqlRuleSnapshotLoader implements RuleSnapshotLoader {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(MySqlRuleSnapshotLoader.class);

    private static final String SELECT_RULES_SQL = """
            SELECT rule_key, symbol, rule_name, rule_version, enabled, threshold_value, cooldown_ms,
                   FLOOR(UNIX_TIMESTAMP(updated_at) * 1000) AS updated_at_ms
            FROM rules
            ORDER BY rule_key ASC
            """;

    private final boolean mysqlEnabled;
    private final String mysqlUrl;
    private final String mysqlUser;
    private final String mysqlPassword;
    private final RuleDefinition[] defaultRules;

    public MySqlRuleSnapshotLoader(
            boolean mysqlEnabled,
            String mysqlUrl,
            String mysqlUser,
            String mysqlPassword,
            Map<String, RuleDefinition> defaultRules) {
        this.mysqlEnabled = mysqlEnabled;
        this.mysqlUrl = mysqlUrl;
        this.mysqlUser = mysqlUser;
        this.mysqlPassword = mysqlPassword;
        this.defaultRules = (defaultRules == null || defaultRules.isEmpty())
                ? new RuleDefinition[0]
                : defaultRules.values().toArray(RuleDefinition[]::new);
    }

    @Override
    public Map<String, RuleDefinition> loadInitialRules() {
        Map<String, RuleDefinition> resolved = new LinkedHashMap<>();
        for (RuleDefinition rule : defaultRules) {
            if (rule != null && rule.getRuleKey() != null) {
                resolved.put(rule.getRuleKey(), rule);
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
             PreparedStatement stmt = conn.prepareStatement(SELECT_RULES_SQL);
             ResultSet rs = stmt.executeQuery()) {
            int loadedCount = 0;
            while (rs.next()) {
                RuleDefinition rule = new RuleDefinition(
                        rs.getString("rule_key"),
                        rs.getString("symbol"),
                        rs.getString("rule_name"),
                        rs.getInt("rule_version"),
                        rs.getBoolean("enabled"),
                        rs.getBigDecimal("threshold_value"),
                        rs.getLong("cooldown_ms"),
                        rs.getLong("updated_at_ms"));
                resolved.put(rule.getRuleKey(), rule);
                loadedCount++;
            }
            LOG.info("Loaded {} rule(s) from MySQL into open() cold-start fallback", loadedCount);
        } catch (Exception e) {
            LOG.warn(
                    "Could not load initial rules from MySQL ({}); continuing with built-in defaults",
                    e.getMessage());
        }
        return resolved;
    }
}
