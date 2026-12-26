package com.crypto.monitor.common.risk;

import java.math.BigDecimal;
import java.util.Objects;

/**
 * Throttled live mark price update broadcast to Flink portfolio risk evaluators.
 * Strict Flink POJO.
 */
public class MarkPriceTick {

    private String symbol;
    private BigDecimal price;
    private long eventTime;

    public MarkPriceTick() {
    }

    public MarkPriceTick(String symbol, BigDecimal price, long eventTime) {
        this.symbol = symbol;
        this.price = price;
        this.eventTime = eventTime;
    }

    public String getSymbol() {
        return symbol;
    }

    public void setSymbol(String symbol) {
        this.symbol = symbol;
    }

    public BigDecimal getPrice() {
        return price;
    }

    public void setPrice(BigDecimal price) {
        this.price = price;
    }

    public long getEventTime() {
        return eventTime;
    }

    public void setEventTime(long eventTime) {
        this.eventTime = eventTime;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof MarkPriceTick that)) {
            return false;
        }
        return eventTime == that.eventTime
                && Objects.equals(symbol, that.symbol)
                && Objects.equals(price, that.price);
    }

    @Override
    public int hashCode() {
        return Objects.hash(symbol, price, eventTime);
    }

    @Override
    public String toString() {
        return "MarkPriceTick{"
                + "symbol='" + symbol + '\''
                + ", price=" + price
                + ", eventTime=" + eventTime
                + '}';
    }
}
