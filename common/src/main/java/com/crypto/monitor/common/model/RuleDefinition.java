package com.crypto.monitor.common.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.Objects;

/**
 * Versioned anomaly rule definition stored in MySQL and broadcast via Kafka {@code rule-changes}.
 * Must remain a strict Flink POJO (no Kryo fallback).
 */
public class RuleDefinition implements Serializable {

    private static final long serialVersionUID = 1L;

    public static final String WILDCARD_SYMBOL = "*";
    public static final String FIXED_PRICE_MOVE_1M = "FIXED_PRICE_MOVE_1M";
    public static final String VOLUME_SURGE_1M = "VOLUME_SURGE_1M";
    public static final String RETURN_ZSCORE_1M = "RETURN_ZSCORE_1M";
    public static final String VWAP_DEVIATION_1M = "VWAP_DEVIATION_1M";
    public static final String ML_ISOLATION_FOREST = "ML_ISOLATION_FOREST";

    private String ruleKey;
    private String symbol;
    private String ruleName;
    private int ruleVersion;
    private boolean enabled;
    private BigDecimal thresholdValue;
    private long cooldownMs;
    private long updatedAt;

    public RuleDefinition() {
    }

    public RuleDefinition(
            String ruleKey,
            String symbol,
            String ruleName,
            int ruleVersion,
            boolean enabled,
            BigDecimal thresholdValue,
            long cooldownMs,
            long updatedAt) {
        this.ruleKey = ruleKey;
        this.symbol = symbol;
        this.ruleName = ruleName;
        this.ruleVersion = ruleVersion;
        this.enabled = enabled;
        this.thresholdValue = thresholdValue;
        this.cooldownMs = cooldownMs;
        this.updatedAt = updatedAt;
    }

    public static String ruleKeyFor(String symbol, String ruleName) {
        return symbol + ":" + ruleName;
    }

    public String getRuleKey() {
        return ruleKey;
    }

    public void setRuleKey(String ruleKey) {
        this.ruleKey = ruleKey;
    }

    public String getSymbol() {
        return symbol;
    }

    public void setSymbol(String symbol) {
        this.symbol = symbol;
    }

    public String getRuleName() {
        return ruleName;
    }

    public void setRuleName(String ruleName) {
        this.ruleName = ruleName;
    }

    public int getRuleVersion() {
        return ruleVersion;
    }

    public void setRuleVersion(int ruleVersion) {
        this.ruleVersion = ruleVersion;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public BigDecimal getThresholdValue() {
        return thresholdValue;
    }

    public void setThresholdValue(BigDecimal thresholdValue) {
        this.thresholdValue = thresholdValue;
    }

    public long getCooldownMs() {
        return cooldownMs;
    }

    public void setCooldownMs(long cooldownMs) {
        this.cooldownMs = cooldownMs;
    }

    public long getUpdatedAt() {
        return updatedAt;
    }

    public void setUpdatedAt(long updatedAt) {
        this.updatedAt = updatedAt;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof RuleDefinition that)) {
            return false;
        }
        return ruleVersion == that.ruleVersion
                && enabled == that.enabled
                && cooldownMs == that.cooldownMs
                && updatedAt == that.updatedAt
                && Objects.equals(ruleKey, that.ruleKey)
                && Objects.equals(symbol, that.symbol)
                && Objects.equals(ruleName, that.ruleName)
                && Objects.equals(thresholdValue, that.thresholdValue);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                ruleKey,
                symbol,
                ruleName,
                ruleVersion,
                enabled,
                thresholdValue,
                cooldownMs,
                updatedAt);
    }

    @Override
    public String toString() {
        return "RuleDefinition{"
                + "ruleKey='" + ruleKey + '\''
                + ", symbol='" + symbol + '\''
                + ", ruleName='" + ruleName + '\''
                + ", ruleVersion=" + ruleVersion
                + ", enabled=" + enabled
                + ", thresholdValue=" + thresholdValue
                + ", cooldownMs=" + cooldownMs
                + ", updatedAt=" + updatedAt
                + '}';
    }
}
