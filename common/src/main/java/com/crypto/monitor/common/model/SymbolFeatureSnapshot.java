package com.crypto.monitor.common.model;

import java.math.BigDecimal;
import java.util.Objects;

/**
 * Per-symbol latest market feature snapshot emitted once per window slide for Redis serving.
 * Must remain a strict Flink POJO (no Kryo fallback).
 */
public class SymbolFeatureSnapshot {

    private String symbol;
    private long eventTime;
    private BigDecimal latestPrice;
    private BigDecimal priceChange1m;
    private BigDecimal priceChange5m;
    private BigDecimal priceChange15m;
    private BigDecimal volume1m;
    private BigDecimal volumeBaselineMean;
    private BigDecimal vwap1m;
    private long tradeCount1m;
    private long windowStart;
    private boolean containsBackfilled;
    private BigDecimal highLowSpread;
    private BigDecimal tradeCountBaselineMean;
    private BigDecimal mlAnomalyScore;
    private String mlModelVersion;
    private String mlRegime;
    private String mlRegimeReason;
    private long mlRegimeUpdatedAt;

    public SymbolFeatureSnapshot() {
    }

    public SymbolFeatureSnapshot(
            String symbol,
            long eventTime,
            BigDecimal latestPrice,
            BigDecimal priceChange1m,
            BigDecimal priceChange5m,
            BigDecimal priceChange15m,
            BigDecimal volume1m,
            BigDecimal volumeBaselineMean,
            BigDecimal vwap1m,
            long tradeCount1m) {
        this.symbol = symbol;
        this.eventTime = eventTime;
        this.latestPrice = latestPrice;
        this.priceChange1m = priceChange1m;
        this.priceChange5m = priceChange5m;
        this.priceChange15m = priceChange15m;
        this.volume1m = volume1m;
        this.volumeBaselineMean = volumeBaselineMean;
        this.vwap1m = vwap1m;
        this.tradeCount1m = tradeCount1m;
    }

    public SymbolFeatureSnapshot copy() {
        SymbolFeatureSnapshot copy = new SymbolFeatureSnapshot(
                symbol,
                eventTime,
                latestPrice,
                priceChange1m,
                priceChange5m,
                priceChange15m,
                volume1m,
                volumeBaselineMean,
                vwap1m,
                tradeCount1m);
        copy.setWindowStart(windowStart);
        copy.setContainsBackfilled(containsBackfilled);
        copy.setHighLowSpread(highLowSpread);
        copy.setTradeCountBaselineMean(tradeCountBaselineMean);
        copy.setMlAnomalyScore(mlAnomalyScore);
        copy.setMlModelVersion(mlModelVersion);
        copy.setMlRegime(mlRegime);
        copy.setMlRegimeReason(mlRegimeReason);
        copy.setMlRegimeUpdatedAt(mlRegimeUpdatedAt);
        return copy;
    }

    public static SymbolFeatureSnapshot fromWindowMetric(WindowMetric metric) {
        return new SymbolFeatureSnapshot(
                metric.getSymbol(),
                metric.getWindowEnd(),
                metric.getLastPrice(),
                metric.getPriceChange(),
                null,
                null,
                metric.getVolume(),
                null,
                metric.getVwap(),
                metric.getTradeCount());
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

    public BigDecimal getLatestPrice() {
        return latestPrice;
    }

    public void setLatestPrice(BigDecimal latestPrice) {
        this.latestPrice = latestPrice;
    }

    public BigDecimal getPriceChange1m() {
        return priceChange1m;
    }

    public void setPriceChange1m(BigDecimal priceChange1m) {
        this.priceChange1m = priceChange1m;
    }

    public BigDecimal getPriceChange5m() {
        return priceChange5m;
    }

    public void setPriceChange5m(BigDecimal priceChange5m) {
        this.priceChange5m = priceChange5m;
    }

    public BigDecimal getPriceChange15m() {
        return priceChange15m;
    }

    public void setPriceChange15m(BigDecimal priceChange15m) {
        this.priceChange15m = priceChange15m;
    }

    public BigDecimal getVolume1m() {
        return volume1m;
    }

    public void setVolume1m(BigDecimal volume1m) {
        this.volume1m = volume1m;
    }

    public BigDecimal getVolumeBaselineMean() {
        return volumeBaselineMean;
    }

    public void setVolumeBaselineMean(BigDecimal volumeBaselineMean) {
        this.volumeBaselineMean = volumeBaselineMean;
    }

    public BigDecimal getVwap1m() {
        return vwap1m;
    }

    public void setVwap1m(BigDecimal vwap1m) {
        this.vwap1m = vwap1m;
    }

    public long getTradeCount1m() {
        return tradeCount1m;
    }

    public void setTradeCount1m(long tradeCount1m) {
        this.tradeCount1m = tradeCount1m;
    }

    public long getWindowStart() {
        return windowStart;
    }

    public void setWindowStart(long windowStart) {
        this.windowStart = windowStart;
    }

    public boolean isContainsBackfilled() {
        return containsBackfilled;
    }

    public void setContainsBackfilled(boolean containsBackfilled) {
        this.containsBackfilled = containsBackfilled;
    }

    public BigDecimal getHighLowSpread() {
        return highLowSpread;
    }

    public void setHighLowSpread(BigDecimal highLowSpread) {
        this.highLowSpread = highLowSpread;
    }

    public BigDecimal getTradeCountBaselineMean() {
        return tradeCountBaselineMean;
    }

    public void setTradeCountBaselineMean(BigDecimal tradeCountBaselineMean) {
        this.tradeCountBaselineMean = tradeCountBaselineMean;
    }

    public BigDecimal getMlAnomalyScore() {
        return mlAnomalyScore;
    }

    public void setMlAnomalyScore(BigDecimal mlAnomalyScore) {
        this.mlAnomalyScore = mlAnomalyScore;
    }

    public String getMlModelVersion() {
        return mlModelVersion;
    }

    public void setMlModelVersion(String mlModelVersion) {
        this.mlModelVersion = mlModelVersion;
    }

    public String getMlRegime() {
        return mlRegime;
    }

    public void setMlRegime(String mlRegime) {
        this.mlRegime = mlRegime;
    }

    public String getMlRegimeReason() {
        return mlRegimeReason;
    }

    public void setMlRegimeReason(String mlRegimeReason) {
        this.mlRegimeReason = mlRegimeReason;
    }

    public long getMlRegimeUpdatedAt() {
        return mlRegimeUpdatedAt;
    }

    public void setMlRegimeUpdatedAt(long mlRegimeUpdatedAt) {
        this.mlRegimeUpdatedAt = mlRegimeUpdatedAt;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof SymbolFeatureSnapshot that)) {
            return false;
        }
        return eventTime == that.eventTime
                && tradeCount1m == that.tradeCount1m
                && windowStart == that.windowStart
                && containsBackfilled == that.containsBackfilled
                && mlRegimeUpdatedAt == that.mlRegimeUpdatedAt
                && Objects.equals(symbol, that.symbol)
                && Objects.equals(latestPrice, that.latestPrice)
                && Objects.equals(priceChange1m, that.priceChange1m)
                && Objects.equals(priceChange5m, that.priceChange5m)
                && Objects.equals(priceChange15m, that.priceChange15m)
                && Objects.equals(volume1m, that.volume1m)
                && Objects.equals(volumeBaselineMean, that.volumeBaselineMean)
                && Objects.equals(vwap1m, that.vwap1m)
                && Objects.equals(highLowSpread, that.highLowSpread)
                && Objects.equals(tradeCountBaselineMean, that.tradeCountBaselineMean)
                && Objects.equals(mlAnomalyScore, that.mlAnomalyScore)
                && Objects.equals(mlModelVersion, that.mlModelVersion)
                && Objects.equals(mlRegime, that.mlRegime)
                && Objects.equals(mlRegimeReason, that.mlRegimeReason);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                symbol,
                eventTime,
                latestPrice,
                priceChange1m,
                priceChange5m,
                priceChange15m,
                volume1m,
                volumeBaselineMean,
                vwap1m,
                tradeCount1m,
                windowStart,
                containsBackfilled,
                highLowSpread,
                tradeCountBaselineMean,
                mlAnomalyScore,
                mlModelVersion,
                mlRegime,
                mlRegimeReason,
                mlRegimeUpdatedAt);
    }

    @Override
    public String toString() {
        return "SymbolFeatureSnapshot{"
                + "symbol='" + symbol + '\''
                + ", eventTime=" + eventTime
                + ", latestPrice=" + latestPrice
                + ", priceChange1m=" + priceChange1m
                + ", priceChange5m=" + priceChange5m
                + ", priceChange15m=" + priceChange15m
                + ", volume1m=" + volume1m
                + ", volumeBaselineMean=" + volumeBaselineMean
                + ", vwap1m=" + vwap1m
                + ", tradeCount1m=" + tradeCount1m
                + ", windowStart=" + windowStart
                + ", containsBackfilled=" + containsBackfilled
                + ", highLowSpread=" + highLowSpread
                + ", tradeCountBaselineMean=" + tradeCountBaselineMean
                + ", mlAnomalyScore=" + mlAnomalyScore
                + ", mlModelVersion='" + mlModelVersion + '\''
                + ", mlRegime='" + mlRegime + '\''
                + ", mlRegimeReason='" + mlRegimeReason + '\''
                + ", mlRegimeUpdatedAt=" + mlRegimeUpdatedAt
                + '}';
    }
}
