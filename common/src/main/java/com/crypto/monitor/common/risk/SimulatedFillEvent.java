package com.crypto.monitor.common.risk;

import java.math.BigDecimal;
import java.util.Objects;

/**
 * Simulated execution event keyed by {@code accountId} and deduplicated by {@code execId}.
 * Strict Flink POJO.
 */
public class SimulatedFillEvent {

    private String execId;
    private String orderId;
    private String accountId;
    private String symbol;
    private String side;
    private BigDecimal fillQuantity;
    private BigDecimal fillPrice;
    private BigDecimal fee;
    private long eventTime;

    public SimulatedFillEvent() {
    }

    public SimulatedFillEvent(
            String execId,
            String orderId,
            String accountId,
            String symbol,
            String side,
            BigDecimal fillQuantity,
            BigDecimal fillPrice,
            BigDecimal fee,
            long eventTime) {
        this.execId = execId;
        this.orderId = orderId;
        this.accountId = accountId;
        this.symbol = symbol;
        this.side = side;
        this.fillQuantity = fillQuantity;
        this.fillPrice = fillPrice;
        this.fee = fee;
        this.eventTime = eventTime;
    }

    public String getExecId() {
        return execId;
    }

    public void setExecId(String execId) {
        this.execId = execId;
    }

    public String getOrderId() {
        return orderId;
    }

    public void setOrderId(String orderId) {
        this.orderId = orderId;
    }

    public String getAccountId() {
        return accountId;
    }

    public void setAccountId(String accountId) {
        this.accountId = accountId;
    }

    public String getSymbol() {
        return symbol;
    }

    public void setSymbol(String symbol) {
        this.symbol = symbol;
    }

    public String getSide() {
        return side;
    }

    public void setSide(String side) {
        this.side = side;
    }

    public BigDecimal getFillQuantity() {
        return fillQuantity;
    }

    public void setFillQuantity(BigDecimal fillQuantity) {
        this.fillQuantity = fillQuantity;
    }

    public BigDecimal getFillPrice() {
        return fillPrice;
    }

    public void setFillPrice(BigDecimal fillPrice) {
        this.fillPrice = fillPrice;
    }

    public BigDecimal getFee() {
        return fee;
    }

    public void setFee(BigDecimal fee) {
        this.fee = fee;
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
        if (!(o instanceof SimulatedFillEvent that)) {
            return false;
        }
        return eventTime == that.eventTime
                && Objects.equals(execId, that.execId)
                && Objects.equals(orderId, that.orderId)
                && Objects.equals(accountId, that.accountId)
                && Objects.equals(symbol, that.symbol)
                && Objects.equals(side, that.side)
                && Objects.equals(fillQuantity, that.fillQuantity)
                && Objects.equals(fillPrice, that.fillPrice)
                && Objects.equals(fee, that.fee);
    }

    @Override
    public int hashCode() {
        return Objects.hash(execId, orderId, accountId, symbol, side, fillQuantity, fillPrice, fee, eventTime);
    }

    @Override
    public String toString() {
        return "SimulatedFillEvent{"
                + "execId='" + execId + '\''
                + ", orderId='" + orderId + '\''
                + ", accountId='" + accountId + '\''
                + ", symbol='" + symbol + '\''
                + ", side='" + side + '\''
                + ", fillQuantity=" + fillQuantity
                + ", fillPrice=" + fillPrice
                + ", fee=" + fee
                + ", eventTime=" + eventTime
                + '}';
    }
}
