package com.crypto.monitor.common.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.Objects;

/**
 * Multivariate ONNX ML anomaly score event emitted once per scored window slide.
 * Must remain a strict Flink POJO (no Kryo fallback).
 */
public class MlAnomalyScoreEvent implements Serializable {

    private static final long serialVersionUID = 1L;

    private String symbol;
    private long eventTime;
    private long windowStart;
    private long windowEnd;
    private String modelName;
    private String modelVersion;
    private BigDecimal anomalyScore;
    private BigDecimal rawScore;
    private boolean anomaly;
    private String severity;
    private long inferenceLatencyUs;
    private BigDecimal priceChange1m;
    private BigDecimal highLowSpread;
    private BigDecimal volumeRatio;
    private BigDecimal tradeCountRatio;

    public MlAnomalyScoreEvent() {
    }

    public MlAnomalyScoreEvent(
            String symbol,
            long eventTime,
            long windowStart,
            long windowEnd,
            String modelName,
            String modelVersion,
            BigDecimal anomalyScore,
            BigDecimal rawScore,
            boolean anomaly,
            String severity,
            long inferenceLatencyUs,
            BigDecimal priceChange1m,
            BigDecimal highLowSpread,
            BigDecimal volumeRatio,
            BigDecimal tradeCountRatio) {
        this.symbol = symbol;
        this.eventTime = eventTime;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.modelName = modelName;
        this.modelVersion = modelVersion;
        this.anomalyScore = anomalyScore;
        this.rawScore = rawScore;
        this.anomaly = anomaly;
        this.severity = severity;
        this.inferenceLatencyUs = inferenceLatencyUs;
        this.priceChange1m = priceChange1m;
        this.highLowSpread = highLowSpread;
        this.volumeRatio = volumeRatio;
        this.tradeCountRatio = tradeCountRatio;
    }

    public String getSymbol() {
        return symbol;
    }

    public void setSymbol(String symbol) {
        this.symbol = symbol;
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

    public String getModelName() {
        return modelName;
    }

    public void setModelName(String modelName) {
        this.modelName = modelName;
    }

    public String getModelVersion() {
        return modelVersion;
    }

    public void setModelVersion(String modelVersion) {
        this.modelVersion = modelVersion;
    }

    public BigDecimal getAnomalyScore() {
        return anomalyScore;
    }

    public void setAnomalyScore(BigDecimal anomalyScore) {
        this.anomalyScore = anomalyScore;
    }

    public BigDecimal getRawScore() {
        return rawScore;
    }

    public void setRawScore(BigDecimal rawScore) {
        this.rawScore = rawScore;
    }

    public boolean isAnomaly() {
        return anomaly;
    }

    public void setAnomaly(boolean anomaly) {
        this.anomaly = anomaly;
    }

    public String getSeverity() {
        return severity;
    }

    public void setSeverity(String severity) {
        this.severity = severity;
    }

    public long getInferenceLatencyUs() {
        return inferenceLatencyUs;
    }

    public void setInferenceLatencyUs(long inferenceLatencyUs) {
        this.inferenceLatencyUs = inferenceLatencyUs;
    }

    public BigDecimal getPriceChange1m() {
        return priceChange1m;
    }

    public void setPriceChange1m(BigDecimal priceChange1m) {
        this.priceChange1m = priceChange1m;
    }

    public BigDecimal getHighLowSpread() {
        return highLowSpread;
    }

    public void setHighLowSpread(BigDecimal highLowSpread) {
        this.highLowSpread = highLowSpread;
    }

    public BigDecimal getVolumeRatio() {
        return volumeRatio;
    }

    public void setVolumeRatio(BigDecimal volumeRatio) {
        this.volumeRatio = volumeRatio;
    }

    public BigDecimal getTradeCountRatio() {
        return tradeCountRatio;
    }

    public void setTradeCountRatio(BigDecimal tradeCountRatio) {
        this.tradeCountRatio = tradeCountRatio;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof MlAnomalyScoreEvent that)) {
            return false;
        }
        return eventTime == that.eventTime
                && windowStart == that.windowStart
                && windowEnd == that.windowEnd
                && anomaly == that.anomaly
                && inferenceLatencyUs == that.inferenceLatencyUs
                && Objects.equals(symbol, that.symbol)
                && Objects.equals(modelName, that.modelName)
                && Objects.equals(modelVersion, that.modelVersion)
                && Objects.equals(anomalyScore, that.anomalyScore)
                && Objects.equals(rawScore, that.rawScore)
                && Objects.equals(severity, that.severity)
                && Objects.equals(priceChange1m, that.priceChange1m)
                && Objects.equals(highLowSpread, that.highLowSpread)
                && Objects.equals(volumeRatio, that.volumeRatio)
                && Objects.equals(tradeCountRatio, that.tradeCountRatio);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                symbol,
                eventTime,
                windowStart,
                windowEnd,
                modelName,
                modelVersion,
                anomalyScore,
                rawScore,
                anomaly,
                severity,
                inferenceLatencyUs,
                priceChange1m,
                highLowSpread,
                volumeRatio,
                tradeCountRatio);
    }

    @Override
    public String toString() {
        return "MlAnomalyScoreEvent{"
                + "symbol='" + symbol + '\''
                + ", eventTime=" + eventTime
                + ", windowStart=" + windowStart
                + ", windowEnd=" + windowEnd
                + ", modelName='" + modelName + '\''
                + ", modelVersion='" + modelVersion + '\''
                + ", anomalyScore=" + anomalyScore
                + ", rawScore=" + rawScore
                + ", anomaly=" + anomaly
                + ", severity='" + severity + '\''
                + ", inferenceLatencyUs=" + inferenceLatencyUs
                + ", priceChange1m=" + priceChange1m
                + ", highLowSpread=" + highLowSpread
                + ", volumeRatio=" + volumeRatio
                + ", tradeCountRatio=" + tradeCountRatio
                + '}';
    }
}
