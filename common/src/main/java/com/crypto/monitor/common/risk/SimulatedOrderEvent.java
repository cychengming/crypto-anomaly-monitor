package com.crypto.monitor.common.risk;

import java.math.BigDecimal;
import java.util.Objects;

/**
 * Simulated order lifecycle event emitted by {@code risk-gateway} to Kafka {@code simulated-orders}.
 * Strict Flink POJO.
 */
public class SimulatedOrderEvent {

    private String orderId;
    private String accountId;
    private String symbol;
    private String side;
    private String orderType;
    private BigDecimal quantity;
    private BigDecimal limitPrice;
    private BigDecimal markPrice;
    private String status;
    private String rejectReason;
    private boolean reduceOnly;
    private long eventTime;

    public SimulatedOrderEvent() {
    }

    public SimulatedOrderEvent(
            String orderId,
            String accountId,
            String symbol,
            String side,
            String orderType,
            BigDecimal quantity,
            BigDecimal limitPrice,
            BigDecimal markPrice,
            String status,
            String rejectReason,
            boolean reduceOnly,
            long eventTime) {
        this.orderId = orderId;
        this.accountId = accountId;
        this.symbol = symbol;
        this.side = side;
        this.orderType = orderType;
        this.quantity = quantity;
        this.limitPrice = limitPrice;
        this.markPrice = markPrice;
        this.status = status;
        this.rejectReason = rejectReason;
        this.reduceOnly = reduceOnly;
        this.eventTime = eventTime;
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

    public String getOrderType() {
        return orderType;
    }

    public void setOrderType(String orderType) {
        this.orderType = orderType;
    }

    public BigDecimal getQuantity() {
        return quantity;
    }

    public void setQuantity(BigDecimal quantity) {
        this.quantity = quantity;
    }

    public BigDecimal getLimitPrice() {
        return limitPrice;
    }

    public void setLimitPrice(BigDecimal limitPrice) {
        this.limitPrice = limitPrice;
    }

    public BigDecimal getMarkPrice() {
        return markPrice;
    }

    public void setMarkPrice(BigDecimal markPrice) {
        this.markPrice = markPrice;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public String getRejectReason() {
        return rejectReason;
    }

    public void setRejectReason(String rejectReason) {
        this.rejectReason = rejectReason;
    }

    public boolean isReduceOnly() {
        return reduceOnly;
    }

    public void setReduceOnly(boolean reduceOnly) {
        this.reduceOnly = reduceOnly;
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
        if (!(o instanceof SimulatedOrderEvent that)) {
            return false;
        }
        return reduceOnly == that.reduceOnly
                && eventTime == that.eventTime
                && Objects.equals(orderId, that.orderId)
                && Objects.equals(accountId, that.accountId)
                && Objects.equals(symbol, that.symbol)
                && Objects.equals(side, that.side)
                && Objects.equals(orderType, that.orderType)
                && Objects.equals(quantity, that.quantity)
                && Objects.equals(limitPrice, that.limitPrice)
                && Objects.equals(markPrice, that.markPrice)
                && Objects.equals(status, that.status)
                && Objects.equals(rejectReason, that.rejectReason);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                orderId,
                accountId,
                symbol,
                side,
                orderType,
                quantity,
                limitPrice,
                markPrice,
                status,
                rejectReason,
                reduceOnly,
                eventTime);
    }

    @Override
    public String toString() {
        return "SimulatedOrderEvent{"
                + "orderId='" + orderId + '\''
                + ", accountId='" + accountId + '\''
                + ", symbol='" + symbol + '\''
                + ", side='" + side + '\''
                + ", orderType='" + orderType + '\''
                + ", quantity=" + quantity
                + ", limitPrice=" + limitPrice
                + ", markPrice=" + markPrice
                + ", status='" + status + '\''
                + ", rejectReason='" + rejectReason + '\''
                + ", reduceOnly=" + reduceOnly
                + ", eventTime=" + eventTime
                + '}';
    }
}
