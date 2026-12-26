CREATE TABLE IF NOT EXISTS alerts (
    id BIGINT NOT NULL AUTO_INCREMENT,
    symbol VARCHAR(32) NOT NULL,
    rule_name VARCHAR(64) NOT NULL,
    rule_version INT NOT NULL,
    severity VARCHAR(16) NOT NULL,
    event_time BIGINT NOT NULL,
    window_start BIGINT NOT NULL,
    window_end BIGINT NOT NULL,
    observed_value DECIMAL(24, 10) NOT NULL,
    threshold_or_baseline DECIMAL(24, 10) NOT NULL,
    contains_backfilled BOOLEAN NOT NULL DEFAULT FALSE,
    is_late_updated BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    UNIQUE KEY uk_alert_identity (symbol, rule_name, rule_version, window_end),
    KEY idx_alerts_symbol_event_time (symbol, event_time),
    KEY idx_alerts_event_time (event_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS rules (
    id BIGINT NOT NULL AUTO_INCREMENT,
    rule_key VARCHAR(96) NOT NULL,
    symbol VARCHAR(32) NOT NULL,
    rule_name VARCHAR(64) NOT NULL,
    rule_version INT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    threshold_value DECIMAL(24, 10) NOT NULL,
    cooldown_ms BIGINT NOT NULL DEFAULT 60000,
    updated_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    UNIQUE KEY uk_rule_key (rule_key),
    KEY idx_rules_symbol_name (symbol, rule_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO rules (rule_key, symbol, rule_name, rule_version, enabled, threshold_value, cooldown_ms)
VALUES
    ('*:FIXED_PRICE_MOVE_1M', '*', 'FIXED_PRICE_MOVE_1M', 1, TRUE, 0.0050000000, 60000),
    ('*:VOLUME_SURGE_1M', '*', 'VOLUME_SURGE_1M', 1, TRUE, 3.0000000000, 60000),
    ('*:RETURN_ZSCORE_1M', '*', 'RETURN_ZSCORE_1M', 1, TRUE, 3.0000000000, 60000),
    ('*:VWAP_DEVIATION_1M', '*', 'VWAP_DEVIATION_1M', 1, TRUE, 0.0030000000, 60000);
