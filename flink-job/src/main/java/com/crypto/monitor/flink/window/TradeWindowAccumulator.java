package com.crypto.monitor.flink.window;

import java.math.BigDecimal;
import java.util.Objects;

/**
 * Flink POJO accumulator tracking event-time-ordered trade stats within a sliding window.
 */
public class TradeWindowAccumulator {

    private long minTradeTime = Long.MAX_VALUE;
    private long minAggTradeId = Long.MAX_VALUE;
    private BigDecimal firstPrice;

    private long maxTradeTime = Long.MIN_VALUE;
    private long maxAggTradeId = Long.MIN_VALUE;
    private BigDecimal lastPrice;

    private BigDecimal high;
    private BigDecimal low;
    private BigDecimal volume = BigDecimal.ZERO;
    private BigDecimal turnover = BigDecimal.ZERO;
    private long tradeCount;
    private boolean containsBackfilled;

    public TradeWindowAccumulator() {
    }

    public long getMinTradeTime() {
        return minTradeTime;
    }

    public void setMinTradeTime(long minTradeTime) {
        this.minTradeTime = minTradeTime;
    }

    public long getMinAggTradeId() {
        return minAggTradeId;
    }

    public void setMinAggTradeId(long minAggTradeId) {
        this.minAggTradeId = minAggTradeId;
    }

    public BigDecimal getFirstPrice() {
        return firstPrice;
    }

    public void setFirstPrice(BigDecimal firstPrice) {
        this.firstPrice = firstPrice;
    }

    public long getMaxTradeTime() {
        return maxTradeTime;
    }

    public void setMaxTradeTime(long maxTradeTime) {
        this.maxTradeTime = maxTradeTime;
    }

    public long getMaxAggTradeId() {
        return maxAggTradeId;
    }

    public void setMaxAggTradeId(long maxAggTradeId) {
        this.maxAggTradeId = maxAggTradeId;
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
        if (!(o instanceof TradeWindowAccumulator that)) {
            return false;
        }
        return minTradeTime == that.minTradeTime
                && minAggTradeId == that.minAggTradeId
                && maxTradeTime == that.maxTradeTime
                && maxAggTradeId == that.maxAggTradeId
                && tradeCount == that.tradeCount
                && containsBackfilled == that.containsBackfilled
                && Objects.equals(firstPrice, that.firstPrice)
                && Objects.equals(lastPrice, that.lastPrice)
                && Objects.equals(high, that.high)
                && Objects.equals(low, that.low)
                && Objects.equals(volume, that.volume)
                && Objects.equals(turnover, that.turnover);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                minTradeTime,
                minAggTradeId,
                firstPrice,
                maxTradeTime,
                maxAggTradeId,
                lastPrice,
                high,
                low,
                volume,
                turnover,
                tradeCount,
                containsBackfilled);
    }
}
