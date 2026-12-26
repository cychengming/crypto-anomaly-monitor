package com.crypto.monitor.common.model;

import java.math.BigDecimal;
import java.util.Objects;

/**
 * Threshold anomaly alert emitted by the Flink evaluation and suppression stages.
 */
public class ThresholdAlert {

    private String symbol;
    private String ruleName;
    private int ruleVersion;
    private String severity;
    private long eventTime;
    private long windowStart;
    private long windowEnd;
    private BigDecimal observedValue;
    private BigDecimal threshold;
    private boolean containsBackfilled;
    private long detectedAt;
    private boolean lateUpdated;
    private boolean shouldNotify = true;
    private long cooldownMs;
    private long windowTriggerTime;

    public ThresholdAlert() {
    }

    public ThresholdAlert(
            String symbol,
            String ruleName,
            int ruleVersion,
            String severity,
            long eventTime,
            long windowStart,
            long windowEnd,
            BigDecimal observedValue,
            BigDecimal threshold,
            boolean containsBackfilled,
            long detectedAt) {
        this(
                symbol,
                ruleName,
                ruleVersion,
                severity,
                eventTime,
                windowStart,
                windowEnd,
                observedValue,
                threshold,
                containsBackfilled,
                detectedAt,
                false,
                true);
    }

    public ThresholdAlert(
            String symbol,
            String ruleName,
            int ruleVersion,
            String severity,
            long eventTime,
            long windowStart,
            long windowEnd,
            BigDecimal observedValue,
            BigDecimal threshold,
            boolean containsBackfilled,
            long detectedAt,
            boolean lateUpdated,
            boolean shouldNotify) {
        this(
                symbol,
                ruleName,
                ruleVersion,
                severity,
                eventTime,
                windowStart,
                windowEnd,
                observedValue,
                threshold,
                containsBackfilled,
                detectedAt,
                lateUpdated,
                shouldNotify,
                0L);
    }

    public ThresholdAlert(
            String symbol,
            String ruleName,
            int ruleVersion,
            String severity,
            long eventTime,
            long windowStart,
            long windowEnd,
            BigDecimal observedValue,
            BigDecimal threshold,
            boolean containsBackfilled,
            long detectedAt,
            boolean lateUpdated,
            boolean shouldNotify,
            long cooldownMs) {
        this(
                symbol,
                ruleName,
                ruleVersion,
                severity,
                eventTime,
                windowStart,
                windowEnd,
                observedValue,
                threshold,
                containsBackfilled,
                detectedAt,
                lateUpdated,
                shouldNotify,
                cooldownMs,
                0L);
    }

    public ThresholdAlert(
            String symbol,
            String ruleName,
            int ruleVersion,
            String severity,
            long eventTime,
            long windowStart,
            long windowEnd,
            BigDecimal observedValue,
            BigDecimal threshold,
            boolean containsBackfilled,
            long detectedAt,
            boolean lateUpdated,
            boolean shouldNotify,
            long cooldownMs,
            long windowTriggerTime) {
        this.symbol = symbol;
        this.ruleName = ruleName;
        this.ruleVersion = ruleVersion;
        this.severity = severity;
        this.eventTime = eventTime;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.observedValue = observedValue;
        this.threshold = threshold;
        this.containsBackfilled = containsBackfilled;
        this.detectedAt = detectedAt;
        this.lateUpdated = lateUpdated;
        this.shouldNotify = shouldNotify;
        this.cooldownMs = cooldownMs;
        this.windowTriggerTime = windowTriggerTime;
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

    public String getSeverity() {
        return severity;
    }

    public void setSeverity(String severity) {
        this.severity = severity;
    }

    public long getEventTime() {
        return eventTime;
    }

    public void setEventTime(long eventTime) {
        this.eventTime = eventTime;
    }

    public long getWindowStart() {
        return windowStart;
    }

    public void setWindowStart(long windowStart) {
        this.windowStart = windowStart;
    }

    public long getWindowEnd() {
        return windowEnd;
    }

    public void setWindowEnd(long windowEnd) {
        this.windowEnd = windowEnd;
    }

    public BigDecimal getObservedValue() {
        return observedValue;
    }

    public void setObservedValue(BigDecimal observedValue) {
        this.observedValue = observedValue;
    }

    public BigDecimal getThreshold() {
        return threshold;
    }

    public void setThreshold(BigDecimal threshold) {
        this.threshold = threshold;
    }

    public boolean isContainsBackfilled() {
        return containsBackfilled;
    }

    public void setContainsBackfilled(boolean containsBackfilled) {
        this.containsBackfilled = containsBackfilled;
    }

    public long getDetectedAt() {
        return detectedAt;
    }

    public void setDetectedAt(long detectedAt) {
        this.detectedAt = detectedAt;
    }

    public boolean isLateUpdated() {
        return lateUpdated;
    }

    public void setLateUpdated(boolean lateUpdated) {
        this.lateUpdated = lateUpdated;
    }

    public boolean isShouldNotify() {
        return shouldNotify;
    }

    public void setShouldNotify(boolean shouldNotify) {
        this.shouldNotify = shouldNotify;
    }

    public long getCooldownMs() {
        return cooldownMs;
    }

    public void setCooldownMs(long cooldownMs) {
        this.cooldownMs = cooldownMs;
    }

    public long getWindowTriggerTime() {
        return windowTriggerTime;
    }

    public void setWindowTriggerTime(long windowTriggerTime) {
        this.windowTriggerTime = windowTriggerTime;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ThresholdAlert that)) {
            return false;
        }
        return ruleVersion == that.ruleVersion
                && eventTime == that.eventTime
                && windowStart == that.windowStart
                && windowEnd == that.windowEnd
                && containsBackfilled == that.containsBackfilled
                && detectedAt == that.detectedAt
                && lateUpdated == that.lateUpdated
                && shouldNotify == that.shouldNotify
                && cooldownMs == that.cooldownMs
                && windowTriggerTime == that.windowTriggerTime
                && Objects.equals(symbol, that.symbol)
                && Objects.equals(ruleName, that.ruleName)
                && Objects.equals(severity, that.severity)
                && Objects.equals(observedValue, that.observedValue)
                && Objects.equals(threshold, that.threshold);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                symbol,
                ruleName,
                ruleVersion,
                severity,
                eventTime,
                windowStart,
                windowEnd,
                observedValue,
                threshold,
                containsBackfilled,
                detectedAt,
                lateUpdated,
                shouldNotify,
                cooldownMs,
                windowTriggerTime);
    }

    @Override
    public String toString() {
        return "ThresholdAlert{"
                + "symbol='" + symbol + '\''
                + ", ruleName='" + ruleName + '\''
                + ", ruleVersion=" + ruleVersion
                + ", severity='" + severity + '\''
                + ", eventTime=" + eventTime
                + ", windowStart=" + windowStart
                + ", windowEnd=" + windowEnd
                + ", observedValue=" + observedValue
                + ", threshold=" + threshold
                + ", containsBackfilled=" + containsBackfilled
                + ", detectedAt=" + detectedAt
                + ", lateUpdated=" + lateUpdated
                + ", shouldNotify=" + shouldNotify
                + ", cooldownMs=" + cooldownMs
                + ", windowTriggerTime=" + windowTriggerTime
                + '}';
    }
}
