package com.crypto.monitor.common.model;

import java.math.BigDecimal;
import java.util.Objects;

/**
 * Aggregated event-time sliding-window metrics emitted by Flink for a symbol.
 */
public class WindowMetric {

    private String symbol;
    private String windowSize;
    private long windowStart;
    private long windowEnd;
    private long windowTriggerTime;
    private BigDecimal firstPrice;
    private BigDecimal lastPrice;
    private BigDecimal high;
    private BigDecimal low;
    private BigDecimal volume;
    private BigDecimal turnover;
    private long tradeCount;
    private BigDecimal priceChange;
    private BigDecimal vwap;
    private boolean containsBackfilled;

    public WindowMetric() {
    }

    public WindowMetric(
            String symbol,
            String windowSize,
            long windowStart,
            long windowEnd,
            long windowTriggerTime,
            BigDecimal firstPrice,
            BigDecimal lastPrice,
            BigDecimal high,
            BigDecimal low,
            BigDecimal volume,
            BigDecimal turnover,
            long tradeCount,
            BigDecimal priceChange,
            BigDecimal vwap,
            boolean containsBackfilled) {
        this.symbol = symbol;
        this.windowSize = windowSize;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.windowTriggerTime = windowTriggerTime;
        this.firstPrice = firstPrice;
        this.lastPrice = lastPrice;
        this.high = high;
        this.low = low;
        this.volume = volume;
        this.turnover = turnover;
        this.tradeCount = tradeCount;
        this.priceChange = priceChange;
        this.vwap = vwap;
        this.containsBackfilled = containsBackfilled;
    }

    public String getSymbol() {
        return symbol;
    }

    public void setSymbol(String symbol) {
        this.symbol = symbol;
    }

    public String getWindowSize() {
        return windowSize;
    }

    public void setWindowSize(String windowSize) {
        this.windowSize = windowSize;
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

    public long getWindowTriggerTime() {
        return windowTriggerTime;
    }

    public void setWindowTriggerTime(long windowTriggerTime) {
        this.windowTriggerTime = windowTriggerTime;
    }

    public BigDecimal getFirstPrice() {
        return firstPrice;
    }

    public void setFirstPrice(BigDecimal firstPrice) {
        this.firstPrice = firstPrice;
    }

    public BigDecimal getLastPrice() {
        return lastPrice;
    }

    public void setLastPrice(BigDecimal lastPrice) {
        this.lastPrice = lastPrice;
    }

    public BigDecimal getHigh() {
        return high;
    }

    public void setHigh(BigDecimal high) {
        this.high = high;
    }

    public BigDecimal getLow() {
        return low;
    }

    public void setLow(BigDecimal low) {
        this.low = low;
    }

    public BigDecimal getVolume() {
        return volume;
    }

    public void setVolume(BigDecimal volume) {
        this.volume = volume;
    }

    public BigDecimal getTurnover() {
        return turnover;
    }

    public void setTurnover(BigDecimal turnover) {
        this.turnover = turnover;
    }

    public long getTradeCount() {
        return tradeCount;
    }

    public void setTradeCount(long tradeCount) {
        this.tradeCount = tradeCount;
    }

    public BigDecimal getPriceChange() {
        return priceChange;
    }

    public void setPriceChange(BigDecimal priceChange) {
        this.priceChange = priceChange;
    }

    public BigDecimal getVwap() {
        return vwap;
    }

    public void setVwap(BigDecimal vwap) {
        this.vwap = vwap;
    }

    public boolean isContainsBackfilled() {
        return containsBackfilled;
    }

    public void setContainsBackfilled(boolean containsBackfilled) {
        this.containsBackfilled = containsBackfilled;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof WindowMetric that)) {
            return false;
        }
        return windowStart == that.windowStart
                && windowEnd == that.windowEnd
                && windowTriggerTime == that.windowTriggerTime
                && tradeCount == that.tradeCount
                && containsBackfilled == that.containsBackfilled
                && Objects.equals(symbol, that.symbol)
                && Objects.equals(windowSize, that.windowSize)
                && Objects.equals(firstPrice, that.firstPrice)
                && Objects.equals(lastPrice, that.lastPrice)
                && Objects.equals(high, that.high)
                && Objects.equals(low, that.low)
                && Objects.equals(volume, that.volume)
                && Objects.equals(turnover, that.turnover)
                && Objects.equals(priceChange, that.priceChange)
                && Objects.equals(vwap, that.vwap);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                symbol,
                windowSize,
                windowStart,
                windowEnd,
                windowTriggerTime,
                firstPrice,
                lastPrice,
                high,
                low,
                volume,
                turnover,
                tradeCount,
                priceChange,
                vwap,
                containsBackfilled);
    }

    @Override
    public String toString() {
        return "WindowMetric{"
                + "symbol='" + symbol + '\''
                + ", windowSize='" + windowSize + '\''
                + ", windowStart=" + windowStart
                + ", windowEnd=" + windowEnd
                + ", windowTriggerTime=" + windowTriggerTime
                + ", firstPrice=" + firstPrice
                + ", lastPrice=" + lastPrice
                + ", high=" + high
                + ", low=" + low
                + ", volume=" + volume
                + ", turnover=" + turnover
                + ", tradeCount=" + tradeCount
                + ", priceChange=" + priceChange
                + ", vwap=" + vwap
                + ", containsBackfilled=" + containsBackfilled
                + '}';
    }
}
