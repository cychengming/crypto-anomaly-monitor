package com.crypto.monitor.flink.rules;

import java.math.BigDecimal;
import java.util.Objects;

/**
 * Non-overlapping 1-minute boundary summary ({@code windowEnd % 60_000 == 0}) stored in Flink keyed {@code MapState}.
 * Must remain a strict Flink POJO (no Kryo fallback).
 */
public class MinuteSummary {

    private long windowEnd;
    private BigDecimal lastPrice;
    private BigDecimal volume;
    private BigDecimal vwap;
    private long tradeCount;

    public MinuteSummary() {
    }

    public MinuteSummary(
            long windowEnd,
            BigDecimal lastPrice,
            BigDecimal volume,
            BigDecimal vwap,
            long tradeCount) {
        this.windowEnd = windowEnd;
        this.lastPrice = lastPrice;
        this.volume = volume;
        this.vwap = vwap;
        this.tradeCount = tradeCount;
    }

    public long getWindowEnd() {
        return windowEnd;
    }

    public void setWindowEnd(long windowEnd) {
        this.windowEnd = windowEnd;
    }

    public BigDecimal getLastPrice() {
        return lastPrice;
    }

    public void setLastPrice(BigDecimal lastPrice) {
        this.lastPrice = lastPrice;
    }

    public BigDecimal getVolume() {
        return volume;
    }

    public void setVolume(BigDecimal volume) {
        this.volume = volume;
    }

    public BigDecimal getVwap() {
        return vwap;
    }

    public void setVwap(BigDecimal vwap) {
        this.vwap = vwap;
    }

    public long getTradeCount() {
        return tradeCount;
    }

    public void setTradeCount(long tradeCount) {
        this.tradeCount = tradeCount;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof MinuteSummary that)) {
            return false;
        }
        return windowEnd == that.windowEnd
                && tradeCount == that.tradeCount
                && Objects.equals(lastPrice, that.lastPrice)
                && Objects.equals(volume, that.volume)
                && Objects.equals(vwap, that.vwap);
    }

    @Override
    public int hashCode() {
        return Objects.hash(windowEnd, lastPrice, volume, vwap, tradeCount);
    }

    @Override
    public String toString() {
        return "MinuteSummary{"
                + "windowEnd=" + windowEnd
                + ", lastPrice=" + lastPrice
                + ", volume=" + volume
                + ", vwap=" + vwap
                + ", tradeCount=" + tradeCount
                + '}';
    }
}
