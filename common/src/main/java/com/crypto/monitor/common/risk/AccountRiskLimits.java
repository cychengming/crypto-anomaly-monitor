package com.crypto.monitor.common.risk;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.Objects;

/**
 * Per-account simulated risk limits stored in MySQL {@code risk_accounts}.
 * Strict Flink POJO + {@link Serializable}.
 */
public class AccountRiskLimits implements Serializable {

    private static final long serialVersionUID = 1L;

    private String accountId;
    private BigDecimal initialEquity;
    private BigDecimal maxOrderQty;
    private BigDecimal maxOrderNotional;
    private BigDecimal maxSymbolNotional;
    private BigDecimal maxGrossNotional;
    private BigDecimal maxLeverage;
    private BigDecimal priceCollarPct;
    private int maxOrdersPerSec;
    private BigDecimal warnDrawdownPct;
    private BigDecimal reduceOnlyDrawdownPct;
    private BigDecimal haltDrawdownPct;
    private BigDecimal maintenanceMarginRate;

    public AccountRiskLimits() {
    }

    public AccountRiskLimits(
            String accountId,
            BigDecimal initialEquity,
            BigDecimal maxOrderQty,
            BigDecimal maxOrderNotional,
            BigDecimal maxSymbolNotional,
            BigDecimal maxGrossNotional,
            BigDecimal maxLeverage,
            BigDecimal priceCollarPct,
            int maxOrdersPerSec,
            BigDecimal warnDrawdownPct,
            BigDecimal reduceOnlyDrawdownPct,
            BigDecimal haltDrawdownPct,
            BigDecimal maintenanceMarginRate) {
        this.accountId = accountId;
        this.initialEquity = initialEquity;
        this.maxOrderQty = maxOrderQty;
        this.maxOrderNotional = maxOrderNotional;
        this.maxSymbolNotional = maxSymbolNotional;
        this.maxGrossNotional = maxGrossNotional;
        this.maxLeverage = maxLeverage;
        this.priceCollarPct = priceCollarPct;
        this.maxOrdersPerSec = maxOrdersPerSec;
        this.warnDrawdownPct = warnDrawdownPct;
        this.reduceOnlyDrawdownPct = reduceOnlyDrawdownPct;
        this.haltDrawdownPct = haltDrawdownPct;
        this.maintenanceMarginRate = maintenanceMarginRate;
    }

    public static AccountRiskLimits defaultFor(String accountId) {
        return new AccountRiskLimits(
                accountId,
                new BigDecimal("100000.00"),
                new BigDecimal("10.00"),
                new BigDecimal("50000.00"),
                new BigDecimal("150000.00"),
                new BigDecimal("300000.00"),
                new BigDecimal("3.0"),
                new BigDecimal("0.03"),
                10,
                new BigDecimal("0.02"),
                new BigDecimal("0.05"),
                new BigDecimal("0.10"),
                new BigDecimal("0.10"));
    }

    public String getAccountId() {
        return accountId;
    }

    public void setAccountId(String accountId) {
        this.accountId = accountId;
    }

    public BigDecimal getInitialEquity() {
        return initialEquity;
    }

    public void setInitialEquity(BigDecimal initialEquity) {
        this.initialEquity = initialEquity;
    }

    public BigDecimal getMaxOrderQty() {
        return maxOrderQty;
    }

    public void setMaxOrderQty(BigDecimal maxOrderQty) {
        this.maxOrderQty = maxOrderQty;
    }

    public BigDecimal getMaxOrderNotional() {
        return maxOrderNotional;
    }

    public void setMaxOrderNotional(BigDecimal maxOrderNotional) {
        this.maxOrderNotional = maxOrderNotional;
    }

    public BigDecimal getMaxSymbolNotional() {
        return maxSymbolNotional;
    }

    public void setMaxSymbolNotional(BigDecimal maxSymbolNotional) {
        this.maxSymbolNotional = maxSymbolNotional;
    }

    public BigDecimal getMaxGrossNotional() {
        return maxGrossNotional;
    }

    public void setMaxGrossNotional(BigDecimal maxGrossNotional) {
        this.maxGrossNotional = maxGrossNotional;
    }

    public BigDecimal getMaxLeverage() {
        return maxLeverage;
    }

    public void setMaxLeverage(BigDecimal maxLeverage) {
        this.maxLeverage = maxLeverage;
    }

    public BigDecimal getPriceCollarPct() {
        return priceCollarPct;
    }

    public void setPriceCollarPct(BigDecimal priceCollarPct) {
        this.priceCollarPct = priceCollarPct;
    }

    public int getMaxOrdersPerSec() {
        return maxOrdersPerSec;
    }

    public void setMaxOrdersPerSec(int maxOrdersPerSec) {
        this.maxOrdersPerSec = maxOrdersPerSec;
    }

    public BigDecimal getWarnDrawdownPct() {
        return warnDrawdownPct;
    }

    public void setWarnDrawdownPct(BigDecimal warnDrawdownPct) {
        this.warnDrawdownPct = warnDrawdownPct;
    }

    public BigDecimal getReduceOnlyDrawdownPct() {
        return reduceOnlyDrawdownPct;
    }

    public void setReduceOnlyDrawdownPct(BigDecimal reduceOnlyDrawdownPct) {
        this.reduceOnlyDrawdownPct = reduceOnlyDrawdownPct;
    }

    public BigDecimal getHaltDrawdownPct() {
        return haltDrawdownPct;
    }

    public void setHaltDrawdownPct(BigDecimal haltDrawdownPct) {
        this.haltDrawdownPct = haltDrawdownPct;
    }

    public BigDecimal getMaintenanceMarginRate() {
        return maintenanceMarginRate;
    }

    public void setMaintenanceMarginRate(BigDecimal maintenanceMarginRate) {
        this.maintenanceMarginRate = maintenanceMarginRate;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof AccountRiskLimits that)) {
            return false;
        }
        return maxOrdersPerSec == that.maxOrdersPerSec
                && Objects.equals(accountId, that.accountId)
                && Objects.equals(initialEquity, that.initialEquity)
                && Objects.equals(maxOrderQty, that.maxOrderQty)
                && Objects.equals(maxOrderNotional, that.maxOrderNotional)
                && Objects.equals(maxSymbolNotional, that.maxSymbolNotional)
                && Objects.equals(maxGrossNotional, that.maxGrossNotional)
                && Objects.equals(maxLeverage, that.maxLeverage)
                && Objects.equals(priceCollarPct, that.priceCollarPct)
                && Objects.equals(warnDrawdownPct, that.warnDrawdownPct)
                && Objects.equals(reduceOnlyDrawdownPct, that.reduceOnlyDrawdownPct)
                && Objects.equals(haltDrawdownPct, that.haltDrawdownPct)
                && Objects.equals(maintenanceMarginRate, that.maintenanceMarginRate);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                accountId,
                initialEquity,
                maxOrderQty,
                maxOrderNotional,
                maxSymbolNotional,
                maxGrossNotional,
                maxLeverage,
                priceCollarPct,
                maxOrdersPerSec,
                warnDrawdownPct,
                reduceOnlyDrawdownPct,
                haltDrawdownPct,
                maintenanceMarginRate);
    }

    @Override
    public String toString() {
        return "AccountRiskLimits{"
                + "accountId='" + accountId + '\''
                + ", initialEquity=" + initialEquity
                + ", maxOrderQty=" + maxOrderQty
                + ", maxOrderNotional=" + maxOrderNotional
                + ", maxSymbolNotional=" + maxSymbolNotional
                + ", maxGrossNotional=" + maxGrossNotional
                + ", maxLeverage=" + maxLeverage
                + ", priceCollarPct=" + priceCollarPct
                + ", maxOrdersPerSec=" + maxOrdersPerSec
                + ", warnDrawdownPct=" + warnDrawdownPct
                + ", reduceOnlyDrawdownPct=" + reduceOnlyDrawdownPct
                + ", haltDrawdownPct=" + haltDrawdownPct
                + ", maintenanceMarginRate=" + maintenanceMarginRate
                + '}';
    }
}
