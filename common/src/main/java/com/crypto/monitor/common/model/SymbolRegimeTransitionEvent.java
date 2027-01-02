package com.crypto.monitor.common.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.Objects;

/**
 * Emitted whenever a symbol's ONNX ML risk regime transitions ({@code NORMAL}/{@code WARN}/{@code CRITICAL}).
 * Must remain a strict Flink POJO (no Kryo fallback).
 */
public class SymbolRegimeTransitionEvent implements Serializable {

    private static final long serialVersionUID = 1L;

    private String transitionId;
    private String symbol;
    private String previousRegime;
    private String newRegime;
    private double anomalyScore;
    private String modelVersion;
    private String reason;
    private long eventTime;
    private BigDecimal priceChange1m;
    private BigDecimal volume1m;

    public SymbolRegimeTransitionEvent() {
    }

    public SymbolRegimeTransitionEvent(
            String transitionId,
            String symbol,
            String previousRegime,
            String newRegime,
            double anomalyScore,
            String modelVersion,
            String reason,
            long eventTime,
            BigDecimal priceChange1m,
            BigDecimal volume1m) {
        this.transitionId = transitionId;
        this.symbol = symbol;
        this.previousRegime = previousRegime;
        this.newRegime = newRegime;
        this.anomalyScore = anomalyScore;
        this.modelVersion = modelVersion;
        this.reason = reason;
        this.eventTime = eventTime;
        this.priceChange1m = priceChange1m;
        this.volume1m = volume1m;
    }

    public static boolean isRecoveryTransition(SymbolRegimeTransitionEvent event) {
        return event != null
                && SymbolRegimeState.NORMAL.equals(event.getNewRegime())
                && !SymbolRegimeState.NORMAL.equals(event.getPreviousRegime());
    }

    public String getTransitionId() {
        return transitionId;
    }

    public void setTransitionId(String transitionId) {
        this.transitionId = transitionId;
    }

    public String getSymbol() {
        return symbol;
    }

    public void setSymbol(String symbol) {
        this.symbol = symbol;
    }

    public String getPreviousRegime() {
        return previousRegime;
    }

    public void setPreviousRegime(String previousRegime) {
        this.previousRegime = previousRegime;
    }

    public String getNewRegime() {
        return newRegime;
    }

    public void setNewRegime(String newRegime) {
        this.newRegime = newRegime;
    }

    public double getAnomalyScore() {
        return anomalyScore;
    }

    public void setAnomalyScore(double anomalyScore) {
        this.anomalyScore = anomalyScore;
    }

    public String getModelVersion() {
        return modelVersion;
    }

    public void setModelVersion(String modelVersion) {
        this.modelVersion = modelVersion;
    }

    public String getReason() {
        return reason;
    }

    public void setReason(String reason) {
        this.reason = reason;
    }

    public long getEventTime() {
        return eventTime;
    }

    public void setEventTime(long eventTime) {
        this.eventTime = eventTime;
    }

    public BigDecimal getPriceChange1m() {
        return priceChange1m;
    }

    public void setPriceChange1m(BigDecimal priceChange1m) {
        this.priceChange1m = priceChange1m;
    }

    public BigDecimal getVolume1m() {
        return volume1m;
    }

    public void setVolume1m(BigDecimal volume1m) {
        this.volume1m = volume1m;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof SymbolRegimeTransitionEvent that)) {
            return false;
        }
        return Double.compare(that.anomalyScore, anomalyScore) == 0
                && eventTime == that.eventTime
                && Objects.equals(transitionId, that.transitionId)
                && Objects.equals(symbol, that.symbol)
                && Objects.equals(previousRegime, that.previousRegime)
                && Objects.equals(newRegime, that.newRegime)
                && Objects.equals(modelVersion, that.modelVersion)
                && Objects.equals(reason, that.reason)
                && Objects.equals(priceChange1m, that.priceChange1m)
                && Objects.equals(volume1m, that.volume1m);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                transitionId,
                symbol,
                previousRegime,
                newRegime,
                anomalyScore,
                modelVersion,
                reason,
                eventTime,
                priceChange1m,
                volume1m);
    }

    @Override
    public String toString() {
        return "SymbolRegimeTransitionEvent{"
                + "transitionId='" + transitionId + '\''
                + ", symbol='" + symbol + '\''
                + ", previousRegime='" + previousRegime + '\''
                + ", newRegime='" + newRegime + '\''
                + ", anomalyScore=" + anomalyScore
                + ", modelVersion='" + modelVersion + '\''
                + ", reason='" + reason + '\''
                + ", eventTime=" + eventTime
                + ", priceChange1m=" + priceChange1m
                + ", volume1m=" + volume1m
                + '}';
    }
}
