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

CREATE TABLE IF NOT EXISTS risk_accounts (
    account_id VARCHAR(64) NOT NULL,
    initial_equity DECIMAL(24, 8) NOT NULL,
    max_order_qty DECIMAL(24, 8) NOT NULL,
    max_order_notional DECIMAL(24, 8) NOT NULL,
    max_symbol_notional DECIMAL(24, 8) NOT NULL,
    max_gross_notional DECIMAL(24, 8) NOT NULL,
    max_leverage DECIMAL(12, 4) NOT NULL,
    price_collar_pct DECIMAL(12, 6) NOT NULL,
    max_orders_per_sec INT NOT NULL,
    warn_drawdown_pct DECIMAL(12, 6) NOT NULL,
    reduce_only_drawdown_pct DECIMAL(12, 6) NOT NULL,
    halt_drawdown_pct DECIMAL(12, 6) NOT NULL,
    maintenance_margin_rate DECIMAL(12, 6) NOT NULL,
    updated_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (account_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS risk_events (
    id BIGINT NOT NULL AUTO_INCREMENT,
    account_id VARCHAR(64) NOT NULL,
    event_type VARCHAR(32) NOT NULL,
    control_state VARCHAR(24) NOT NULL,
    drawdown_pct DECIMAL(12, 6) NOT NULL,
    margin_utilization DECIMAL(12, 6) NOT NULL,
    equity DECIMAL(24, 8) NOT NULL,
    reason VARCHAR(255) NOT NULL,
    event_time BIGINT NOT NULL,
    created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    UNIQUE KEY uk_risk_event (account_id, event_type, control_state, event_time),
    KEY idx_risk_events_account_time (account_id, event_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS risk_audit_log (
    id BIGINT NOT NULL AUTO_INCREMENT,
    audit_id VARCHAR(64) NULL,
    audit_type VARCHAR(32) NOT NULL,
    account_id VARCHAR(64) NOT NULL,
    order_id VARCHAR(64) NULL,
    symbol VARCHAR(32) NULL,
    side VARCHAR(16) NULL,
    quantity DECIMAL(24, 8) NULL,
    mark_price DECIMAL(24, 8) NULL,
    decision VARCHAR(24) NOT NULL,
    reason VARCHAR(255) NOT NULL,
    actor VARCHAR(64) NOT NULL,
    event_time BIGINT NOT NULL,
    created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    UNIQUE KEY uk_risk_audit_id (audit_id),
    KEY idx_risk_audit_account_time (account_id, event_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO risk_accounts (
    account_id, initial_equity, max_order_qty, max_order_notional, max_symbol_notional,
    max_gross_notional, max_leverage, price_collar_pct, max_orders_per_sec,
    warn_drawdown_pct, reduce_only_drawdown_pct, halt_drawdown_pct, maintenance_margin_rate
) VALUES
    ('acct-steady',     100000.00000000, 10.00000000, 50000.00000000, 150000.00000000, 300000.00000000, 3.0000, 0.030000, 10, 0.020000, 0.050000, 0.100000, 0.100000),
    ('acct-noisy',       50000.00000000,  5.00000000, 20000.00000000,  60000.00000000, 120000.00000000, 2.5000, 0.020000,  5, 0.020000, 0.040000, 0.080000, 0.100000),
    ('acct-aggressive',  25000.00000000,  5.00000000, 25000.00000000,  80000.00000000, 125000.00000000, 5.0000, 0.050000, 20, 0.010000, 0.020000, 0.040000, 0.080000);
