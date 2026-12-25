package com.crypto.monitor.common.model;

import java.math.BigDecimal;
import java.util.Objects;

/**
 * Normalized Binance Spot aggregate trade event shared across collector and Flink operators.
 *
 * <p>Kept as a strict Flink POJO (public no-arg constructor and standard getters/setters)
 * so Flink serializes it with PojoSerializer without Kryo fallback.
 */
public class AggTradeEvent {

    private String symbol;
    private long aggTradeId;
    private BigDecimal price;
    private BigDecimal quantity;
    private long tradeTime;
    private boolean buyerIsMaker;
    private boolean backfilled;
    private long collectorReceiveTime;

    public AggTradeEvent() {
    }

    public AggTradeEvent(
            String symbol,
            long aggTradeId,
            BigDecimal price,
            BigDecimal quantity,
            long tradeTime,
            boolean buyerIsMaker,
            boolean backfilled,
            long collectorReceiveTime) {
        this.symbol = symbol;
        this.aggTradeId = aggTradeId;
        this.price = price;
        this.quantity = quantity;
        this.tradeTime = tradeTime;
        this.buyerIsMaker = buyerIsMaker;
        this.backfilled = backfilled;
        this.collectorReceiveTime = collectorReceiveTime;
    }

    public String getSymbol() {
        return symbol;
    }

    public void setSymbol(String symbol) {
        this.symbol = symbol;
    }

    public long getAggTradeId() {
        return aggTradeId;
    }

    public void setAggTradeId(long aggTradeId) {
        this.aggTradeId = aggTradeId;
    }

    public BigDecimal getPrice() {
        return price;
    }

    public void setPrice(BigDecimal price) {
        this.price = price;
    }

    public BigDecimal getQuantity() {
        return quantity;
    }

    public void setQuantity(BigDecimal quantity) {
        this.quantity = quantity;
    }

    public long getTradeTime() {
        return tradeTime;
    }

    public void setTradeTime(long tradeTime) {
        this.tradeTime = tradeTime;
    }

    public boolean isBuyerIsMaker() {
        return buyerIsMaker;
    }

    public void setBuyerIsMaker(boolean buyerIsMaker) {
        this.buyerIsMaker = buyerIsMaker;
    }

    public boolean isBackfilled() {
        return backfilled;
    }

    public void setBackfilled(boolean backfilled) {
        this.backfilled = backfilled;
    }

    public long getCollectorReceiveTime() {
        return collectorReceiveTime;
    }

    public void setCollectorReceiveTime(long collectorReceiveTime) {
        this.collectorReceiveTime = collectorReceiveTime;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof AggTradeEvent that)) {
            return false;
        }
        return aggTradeId == that.aggTradeId
                && tradeTime == that.tradeTime
                && buyerIsMaker == that.buyerIsMaker
                && backfilled == that.backfilled
                && collectorReceiveTime == that.collectorReceiveTime
                && Objects.equals(symbol, that.symbol)
                && Objects.equals(price, that.price)
                && Objects.equals(quantity, that.quantity);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                symbol,
                aggTradeId,
                price,
                quantity,
                tradeTime,
                buyerIsMaker,
                backfilled,
                collectorReceiveTime);
    }

    @Override
    public String toString() {
        return "AggTradeEvent{"
                + "symbol='" + symbol + '\''
                + ", aggTradeId=" + aggTradeId
                + ", price=" + price
                + ", quantity=" + quantity
                + ", tradeTime=" + tradeTime
                + ", buyerIsMaker=" + buyerIsMaker
                + ", backfilled=" + backfilled
                + ", collectorReceiveTime=" + collectorReceiveTime
                + '}';
    }
}
