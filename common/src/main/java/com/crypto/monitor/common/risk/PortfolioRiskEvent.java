package com.crypto.monitor.common.risk;

import java.math.BigDecimal;
import java.util.Objects;

/**
 * Portfolio risk breach / state transition event persisted to MySQL {@code risk_events}.
 * Strict Flink POJO.
 */
public class PortfolioRiskEvent {

    private String accountId;
    private String eventType;
    private String controlState;
    private BigDecimal drawdownPct;
    private BigDecimal marginUtilization;
    private BigDecimal equity;
    private String reason;
    private long eventTime;

    public PortfolioRiskEvent() {
    }

    public PortfolioRiskEvent(
            String accountId,
            String eventType,
            String controlState,
            BigDecimal drawdownPct,
            BigDecimal marginUtilization,
            BigDecimal equity,
            String reason,
            long eventTime) {
        this.accountId = accountId;
        this.eventType = eventType;
        this.controlState = controlState;
        this.drawdownPct = drawdownPct;
        this.marginUtilization = marginUtilization;
        this.equity = equity;
        this.reason = reason;
        this.eventTime = eventTime;
    }

    public String getAccountId() {
        return accountId;
    }

    public void setAccountId(String accountId) {
        this.accountId = accountId;
    }

    public String getEventType() {
        return eventType;
    }

    public void setEventType(String eventType) {
        this.eventType = eventType;
    }

    public String getControlState() {
        return controlState;
    }

    public void setControlState(String controlState) {
        this.controlState = controlState;
    }

    public BigDecimal getDrawdownPct() {
        return drawdownPct;
    }

    public void setDrawdownPct(BigDecimal drawdownPct) {
        this.drawdownPct = drawdownPct;
    }

    public BigDecimal getMarginUtilization() {
        return marginUtilization;
    }

    public void setMarginUtilization(BigDecimal marginUtilization) {
        this.marginUtilization = marginUtilization;
    }

    public BigDecimal getEquity() {
        return equity;
    }

    public void setEquity(BigDecimal equity) {
        this.equity = equity;
    }

    public String getReason() {
        return reason;
    }

    public void setReason(String reason) {
        this.reason = reason;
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
        if (!(o instanceof PortfolioRiskEvent that)) {
            return false;
        }
        return eventTime == that.eventTime
                && Objects.equals(accountId, that.accountId)
                && Objects.equals(eventType, that.eventType)
                && Objects.equals(controlState, that.controlState)
                && Objects.equals(drawdownPct, that.drawdownPct)
                && Objects.equals(marginUtilization, that.marginUtilization)
                && Objects.equals(equity, that.equity)
                && Objects.equals(reason, that.reason);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                accountId,
                eventType,
                controlState,
                drawdownPct,
                marginUtilization,
                equity,
                reason,
                eventTime);
    }

    @Override
    public String toString() {
        return "PortfolioRiskEvent{"
                + "accountId='" + accountId + '\''
                + ", eventType='" + eventType + '\''
                + ", controlState='" + controlState + '\''
                + ", drawdownPct=" + drawdownPct
                + ", marginUtilization=" + marginUtilization
                + ", equity=" + equity
                + ", reason='" + reason + '\''
                + ", eventTime=" + eventTime
                + '}';
    }
}
