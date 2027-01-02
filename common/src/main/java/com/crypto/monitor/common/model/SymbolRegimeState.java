package com.crypto.monitor.common.model;

import java.io.Serializable;
import java.util.Locale;
import java.util.Objects;

/**
 * Per-symbol keyed Flink {@code ValueState} POJO tracking live ONNX ML anomaly regime and
 * anti-flapping recovery cooldown timestamps. Must remain a strict Flink POJO (no Kryo fallback).
 */
public class SymbolRegimeState implements Serializable {

    private static final long serialVersionUID = 1L;

    public static final String NORMAL = "NORMAL";
    public static final String WARN = "WARN";
    public static final String CRITICAL = "CRITICAL";

    private String symbol;
    private String regime;
    private long lastAnomalyTime;
    private long lastTransitionTime;
    private long cleanNormalSince;
    private double lastAnomalyScore;
    private String reason;
    private String modelVersion;

    public SymbolRegimeState() {
    }

    public SymbolRegimeState(
            String symbol,
            String regime,
            long lastAnomalyTime,
            long lastTransitionTime,
            long cleanNormalSince,
            double lastAnomalyScore,
            String reason,
            String modelVersion) {
        this.symbol = symbol;
        this.regime = normalize(regime);
        this.lastAnomalyTime = lastAnomalyTime;
        this.lastTransitionTime = lastTransitionTime;
        this.cleanNormalSince = cleanNormalSince;
        this.lastAnomalyScore = lastAnomalyScore;
        this.reason = reason;
        this.modelVersion = modelVersion;
    }

    public static String normalize(String value) {
        if (value == null || value.isBlank()) {
            return NORMAL;
        }
        String upper = value.trim().toUpperCase(Locale.ROOT);
        if (CRITICAL.equals(upper)) {
            return CRITICAL;
        }
        if (WARN.equals(upper)) {
            return WARN;
        }
        return NORMAL;
    }

    public static int rank(String value) {
        String normalized = normalize(value);
        if (CRITICAL.equals(normalized)) {
            return 2;
        }
        if (WARN.equals(normalized)) {
            return 1;
        }
        return 0;
    }

    public String getSymbol() {
        return symbol;
    }

    public void setSymbol(String symbol) {
        this.symbol = symbol;
    }

    public String getRegime() {
        return regime;
    }

    public void setRegime(String regime) {
        this.regime = regime;
    }

    public long getLastAnomalyTime() {
        return lastAnomalyTime;
    }

    public void setLastAnomalyTime(long lastAnomalyTime) {
        this.lastAnomalyTime = lastAnomalyTime;
    }

    public long getLastTransitionTime() {
        return lastTransitionTime;
    }

    public void setLastTransitionTime(long lastTransitionTime) {
        this.lastTransitionTime = lastTransitionTime;
    }

    public long getCleanNormalSince() {
        return cleanNormalSince;
    }

    public void setCleanNormalSince(long cleanNormalSince) {
        this.cleanNormalSince = cleanNormalSince;
    }

    public double getLastAnomalyScore() {
        return lastAnomalyScore;
    }

    public void setLastAnomalyScore(double lastAnomalyScore) {
        this.lastAnomalyScore = lastAnomalyScore;
    }

    public String getReason() {
        return reason;
    }

    public void setReason(String reason) {
        this.reason = reason;
    }

    public String getModelVersion() {
        return modelVersion;
    }

    public void setModelVersion(String modelVersion) {
        this.modelVersion = modelVersion;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof SymbolRegimeState that)) {
            return false;
        }
        return lastAnomalyTime == that.lastAnomalyTime
                && lastTransitionTime == that.lastTransitionTime
                && cleanNormalSince == that.cleanNormalSince
                && Double.compare(that.lastAnomalyScore, lastAnomalyScore) == 0
                && Objects.equals(symbol, that.symbol)
                && Objects.equals(regime, that.regime)
                && Objects.equals(reason, that.reason)
                && Objects.equals(modelVersion, that.modelVersion);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                symbol,
                regime,
                lastAnomalyTime,
                lastTransitionTime,
                cleanNormalSince,
                lastAnomalyScore,
                reason,
                modelVersion);
    }

    @Override
    public String toString() {
        return "SymbolRegimeState{"
                + "symbol='" + symbol + '\''
                + ", regime='" + regime + '\''
                + ", lastAnomalyTime=" + lastAnomalyTime
                + ", lastTransitionTime=" + lastTransitionTime
                + ", cleanNormalSince=" + cleanNormalSince
                + ", lastAnomalyScore=" + lastAnomalyScore
                + ", reason='" + reason + '\''
                + ", modelVersion='" + modelVersion + '\''
                + '}';
    }
}
