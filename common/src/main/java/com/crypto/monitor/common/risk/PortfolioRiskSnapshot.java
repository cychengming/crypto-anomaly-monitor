package com.crypto.monitor.common.risk;

import java.math.BigDecimal;
import java.util.Objects;

/**
 * Mark-to-market simulated portfolio risk snapshot emitted by Flink {@code PortfolioRiskJob}.
 * Strict Flink POJO.
 */
public class PortfolioRiskSnapshot {

    private String accountId;
    private long eventTime;
    private BigDecimal cashBalance;
    private BigDecimal equity;
    private BigDecimal peakEquity;
    private BigDecimal realizedPnl;
    private BigDecimal unrealizedPnl;
    private BigDecimal grossExposure;
    private BigDecimal netExposure;
    private BigDecimal maintenanceMargin;
    private BigDecimal marginUtilization;
    private BigDecimal drawdownPct;
    private String controlState;
    private String positionsSummary;

    public PortfolioRiskSnapshot() {
    }

    public PortfolioRiskSnapshot(
            String accountId,
            long eventTime,
            BigDecimal cashBalance,
            BigDecimal equity,
            BigDecimal peakEquity,
            BigDecimal realizedPnl,
            BigDecimal unrealizedPnl,
            BigDecimal grossExposure,
            BigDecimal netExposure,
            BigDecimal maintenanceMargin,
            BigDecimal marginUtilization,
            BigDecimal drawdownPct,
            String controlState,
            String positionsSummary) {
        this.accountId = accountId;
        this.eventTime = eventTime;
        this.cashBalance = cashBalance;
        this.equity = equity;
        this.peakEquity = peakEquity;
        this.realizedPnl = realizedPnl;
        this.unrealizedPnl = unrealizedPnl;
        this.grossExposure = grossExposure;
        this.netExposure = netExposure;
        this.maintenanceMargin = maintenanceMargin;
        this.marginUtilization = marginUtilization;
        this.drawdownPct = drawdownPct;
        this.controlState = controlState;
        this.positionsSummary = positionsSummary;
    }

    public String getAccountId() {
        return accountId;
    }

    public void setAccountId(String accountId) {
        this.accountId = accountId;
    }

    public long getEventTime() {
        return eventTime;
    }

    public void setEventTime(long eventTime) {
        this.eventTime = eventTime;
    }

    public BigDecimal getCashBalance() {
        return cashBalance;
    }

    public void setCashBalance(BigDecimal cashBalance) {
        this.cashBalance = cashBalance;
    }

    public BigDecimal getEquity() {
        return equity;
    }

    public void setEquity(BigDecimal equity) {
        this.equity = equity;
    }

    public BigDecimal getPeakEquity() {
        return peakEquity;
    }

    public void setPeakEquity(BigDecimal peakEquity) {
        this.peakEquity = peakEquity;
    }

    public BigDecimal getRealizedPnl() {
        return realizedPnl;
    }

    public void setRealizedPnl(BigDecimal realizedPnl) {
        this.realizedPnl = realizedPnl;
    }

    public BigDecimal getUnrealizedPnl() {
        return unrealizedPnl;
    }

    public void setUnrealizedPnl(BigDecimal unrealizedPnl) {
        this.unrealizedPnl = unrealizedPnl;
    }

    public BigDecimal getGrossExposure() {
        return grossExposure;
    }

    public void setGrossExposure(BigDecimal grossExposure) {
        this.grossExposure = grossExposure;
    }

    public BigDecimal getNetExposure() {
        return netExposure;
    }

    public void setNetExposure(BigDecimal netExposure) {
        this.netExposure = netExposure;
    }

    public BigDecimal getMaintenanceMargin() {
        return maintenanceMargin;
    }

    public void setMaintenanceMargin(BigDecimal maintenanceMargin) {
        this.maintenanceMargin = maintenanceMargin;
    }

    public BigDecimal getMarginUtilization() {
        return marginUtilization;
    }

    public void setMarginUtilization(BigDecimal marginUtilization) {
        this.marginUtilization = marginUtilization;
    }

    public BigDecimal getDrawdownPct() {
        return drawdownPct;
    }

    public void setDrawdownPct(BigDecimal drawdownPct) {
        this.drawdownPct = drawdownPct;
    }

    public String getControlState() {
        return controlState;
    }

    public void setControlState(String controlState) {
        this.controlState = controlState;
    }

    public String getPositionsSummary() {
        return positionsSummary;
    }

    public void setPositionsSummary(String positionsSummary) {
        this.positionsSummary = positionsSummary;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof PortfolioRiskSnapshot that)) {
            return false;
        }
        return eventTime == that.eventTime
                && Objects.equals(accountId, that.accountId)
                && Objects.equals(cashBalance, that.cashBalance)
                && Objects.equals(equity, that.equity)
                && Objects.equals(peakEquity, that.peakEquity)
                && Objects.equals(realizedPnl, that.realizedPnl)
                && Objects.equals(unrealizedPnl, that.unrealizedPnl)
                && Objects.equals(grossExposure, that.grossExposure)
                && Objects.equals(netExposure, that.netExposure)
                && Objects.equals(maintenanceMargin, that.maintenanceMargin)
                && Objects.equals(marginUtilization, that.marginUtilization)
                && Objects.equals(drawdownPct, that.drawdownPct)
                && Objects.equals(controlState, that.controlState)
                && Objects.equals(positionsSummary, that.positionsSummary);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                accountId,
                eventTime,
                cashBalance,
                equity,
                peakEquity,
                realizedPnl,
                unrealizedPnl,
                grossExposure,
                netExposure,
                maintenanceMargin,
                marginUtilization,
                drawdownPct,
                controlState,
                positionsSummary);
    }

    @Override
    public String toString() {
        return "PortfolioRiskSnapshot{"
                + "accountId='" + accountId + '\''
                + ", eventTime=" + eventTime
                + ", cashBalance=" + cashBalance
                + ", equity=" + equity
                + ", peakEquity=" + peakEquity
                + ", realizedPnl=" + realizedPnl
                + ", unrealizedPnl=" + unrealizedPnl
                + ", grossExposure=" + grossExposure
                + ", netExposure=" + netExposure
                + ", maintenanceMargin=" + maintenanceMargin
                + ", marginUtilization=" + marginUtilization
                + ", drawdownPct=" + drawdownPct
                + ", controlState='" + controlState + '\''
                + ", positionsSummary='" + positionsSummary + '\''
                + '}';
    }
}
