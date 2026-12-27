package com.crypto.monitor.common.risk;

import java.math.BigDecimal;
import java.util.Objects;

/**
 * Immutable audit record emitted asynchronously to Kafka {@code risk-audit} and persisted
 * idempotently into MySQL {@code risk_audit_log} by Flink. Must remain a strict Flink POJO.
 */
public class RiskAuditEvent {

    private String auditId;
    private String auditType;
    private String accountId;
    private String orderId;
    private String symbol;
    private String side;
    private BigDecimal quantity;
    private BigDecimal markPrice;
    private String decision;
    private String reason;
    private String actor;
    private long eventTime;

    public RiskAuditEvent() {
    }

    public RiskAuditEvent(
            String auditId,
            String auditType,
            String accountId,
            String orderId,
            String symbol,
            String side,
            BigDecimal quantity,
            BigDecimal markPrice,
            String decision,
            String reason,
            String actor,
            long eventTime) {
        this.auditId = auditId;
        this.auditType = auditType;
        this.accountId = accountId;
        this.orderId = orderId;
        this.symbol = symbol;
        this.side = side;
        this.quantity = quantity;
        this.markPrice = markPrice;
        this.decision = decision;
        this.reason = reason;
        this.actor = actor;
        this.eventTime = eventTime;
    }

    public String getAuditId() {
        return auditId;
    }

    public void setAuditId(String auditId) {
        this.auditId = auditId;
    }

    public String getAuditType() {
        return auditType;
    }

    public void setAuditType(String auditType) {
        this.auditType = auditType;
    }

    public String getAccountId() {
        return accountId;
    }

    public void setAccountId(String accountId) {
        this.accountId = accountId;
    }

    public String getOrderId() {
        return orderId;
    }

    public void setOrderId(String orderId) {
        this.orderId = orderId;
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

    public BigDecimal getQuantity() {
        return quantity;
    }

    public void setQuantity(BigDecimal quantity) {
        this.quantity = quantity;
    }

    public BigDecimal getMarkPrice() {
        return markPrice;
    }

    public void setMarkPrice(BigDecimal markPrice) {
        this.markPrice = markPrice;
    }

    public String getDecision() {
        return decision;
    }

    public void setDecision(String decision) {
        this.decision = decision;
    }

    public String getReason() {
        return reason;
    }

    public void setReason(String reason) {
        this.reason = reason;
    }

    public String getActor() {
        return actor;
    }

    public void setActor(String actor) {
        this.actor = actor;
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
        if (!(o instanceof RiskAuditEvent that)) {
            return false;
        }
        return eventTime == that.eventTime
                && Objects.equals(auditId, that.auditId)
                && Objects.equals(auditType, that.auditType)
                && Objects.equals(accountId, that.accountId)
                && Objects.equals(orderId, that.orderId)
                && Objects.equals(symbol, that.symbol)
                && Objects.equals(side, that.side)
                && Objects.equals(quantity, that.quantity)
                && Objects.equals(markPrice, that.markPrice)
                && Objects.equals(decision, that.decision)
                && Objects.equals(reason, that.reason)
                && Objects.equals(actor, that.actor);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                auditId, auditType, accountId, orderId, symbol, side,
                quantity, markPrice, decision, reason, actor, eventTime);
    }

    @Override
    public String toString() {
        return "RiskAuditEvent{"
                + "auditId='" + auditId + '\''
                + ", auditType='" + auditType + '\''
                + ", accountId='" + accountId + '\''
                + ", orderId='" + orderId + '\''
                + ", symbol='" + symbol + '\''
                + ", side='" + side + '\''
                + ", decision='" + decision + '\''
                + ", eventTime=" + eventTime
                + '}';
    }
}
