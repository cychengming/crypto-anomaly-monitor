package com.crypto.monitor.flink.risk;

import java.math.BigDecimal;
import java.util.Objects;

/**
 * Per-symbol position entry inside {@link AccountPortfolioState}.
 * Strict Flink POJO.
 */
public class AccountPositionEntry {

    private String symbol;
    private BigDecimal quantity;
    private BigDecimal avgEntryPrice;

    public AccountPositionEntry() {
    }

    public AccountPositionEntry(String symbol, BigDecimal quantity, BigDecimal avgEntryPrice) {
        this.symbol = symbol;
        this.quantity = quantity;
        this.avgEntryPrice = avgEntryPrice;
    }

    public String getSymbol() {
        return symbol;
    }

    public void setSymbol(String symbol) {
        this.symbol = symbol;
    }

    public BigDecimal getQuantity() {
        return quantity;
    }

    public void setQuantity(BigDecimal quantity) {
        this.quantity = quantity;
    }

    public BigDecimal getAvgEntryPrice() {
        return avgEntryPrice;
    }

    public void setAvgEntryPrice(BigDecimal avgEntryPrice) {
        this.avgEntryPrice = avgEntryPrice;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof AccountPositionEntry that)) {
            return false;
        }
        return Objects.equals(symbol, that.symbol)
                && Objects.equals(quantity, that.quantity)
                && Objects.equals(avgEntryPrice, that.avgEntryPrice);
    }

    @Override
    public int hashCode() {
        return Objects.hash(symbol, quantity, avgEntryPrice);
    }

    @Override
    public String toString() {
        return "AccountPositionEntry{"
                + "symbol='" + symbol + '\''
                + ", quantity=" + quantity
                + ", avgEntryPrice=" + avgEntryPrice
                + '}';
    }
}
