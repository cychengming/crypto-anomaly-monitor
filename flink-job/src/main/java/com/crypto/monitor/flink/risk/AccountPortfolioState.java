package com.crypto.monitor.flink.risk;

import com.crypto.monitor.common.risk.RiskControlState;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Keyed Flink {@code ValueState} storing an account's cash, realized PnL, peak equity, latched control state,
 * and open positions as an array POJO (ensuring Flink {@code PojoTypeInfo} / {@code ObjectArrayTypeInfo}
 * serialization without Kryo fallback).
 */
public class AccountPortfolioState {

    private String accountId;
    private BigDecimal cashBalance;
    private BigDecimal realizedPnl;
    private BigDecimal peakEquity;
    private String controlState;
    private boolean warnEmitted;
    private AccountPositionEntry[] positions;

    public AccountPortfolioState() {
        this.positions = new AccountPositionEntry[0];
        this.controlState = RiskControlState.ACTIVE;
        this.realizedPnl = BigDecimal.ZERO;
    }

    public AccountPortfolioState(
            String accountId,
            BigDecimal cashBalance,
            BigDecimal realizedPnl,
            BigDecimal peakEquity,
            String controlState,
            boolean warnEmitted,
            AccountPositionEntry[] positions) {
        this.accountId = accountId;
        this.cashBalance = cashBalance;
        this.realizedPnl = realizedPnl;
        this.peakEquity = peakEquity;
        this.controlState = controlState;
        this.warnEmitted = warnEmitted;
        this.positions = positions != null ? positions : new AccountPositionEntry[0];
    }

    public AccountPositionEntry findPosition(String symbol) {
        if (positions == null) {
            return null;
        }
        for (AccountPositionEntry entry : positions) {
            if (entry != null && symbol.equals(entry.getSymbol())) {
                return entry;
            }
        }
        return null;
    }

    public void upsertPosition(AccountPositionEntry updated) {
        List<AccountPositionEntry> list = new ArrayList<>();
        if (positions != null) {
            for (AccountPositionEntry entry : positions) {
                if (entry != null && !updated.getSymbol().equals(entry.getSymbol())) {
                    list.add(entry);
                }
            }
        }
        if (updated.getQuantity() != null && updated.getQuantity().signum() != 0) {
            list.add(updated);
        }
        this.positions = list.toArray(AccountPositionEntry[]::new);
    }

    public void removePosition(String symbol) {
        if (positions == null || positions.length == 0) {
            return;
        }
        List<AccountPositionEntry> list = new ArrayList<>(positions.length);
        for (AccountPositionEntry entry : positions) {
            if (entry != null && !symbol.equals(entry.getSymbol())) {
                list.add(entry);
            }
        }
        this.positions = list.toArray(AccountPositionEntry[]::new);
    }

    public String getAccountId() {
        return accountId;
    }

    public void setAccountId(String accountId) {
        this.accountId = accountId;
    }

    public BigDecimal getCashBalance() {
        return cashBalance;
    }

    public void setCashBalance(BigDecimal cashBalance) {
        this.cashBalance = cashBalance;
    }

    public BigDecimal getRealizedPnl() {
        return realizedPnl;
    }

    public void setRealizedPnl(BigDecimal realizedPnl) {
        this.realizedPnl = realizedPnl;
    }

    public BigDecimal getPeakEquity() {
        return peakEquity;
    }

    public void setPeakEquity(BigDecimal peakEquity) {
        this.peakEquity = peakEquity;
    }

    public String getControlState() {
        return controlState;
    }

    public void setControlState(String controlState) {
        this.controlState = controlState;
    }

    public boolean isWarnEmitted() {
        return warnEmitted;
    }

    public void setWarnEmitted(boolean warnEmitted) {
        this.warnEmitted = warnEmitted;
    }

    public AccountPositionEntry[] getPositions() {
        return positions;
    }

    public void setPositions(AccountPositionEntry[] positions) {
        this.positions = positions != null ? positions : new AccountPositionEntry[0];
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof AccountPortfolioState that)) {
            return false;
        }
        return warnEmitted == that.warnEmitted
                && Objects.equals(accountId, that.accountId)
                && Objects.equals(cashBalance, that.cashBalance)
                && Objects.equals(realizedPnl, that.realizedPnl)
                && Objects.equals(peakEquity, that.peakEquity)
                && Objects.equals(controlState, that.controlState)
                && Arrays.equals(positions, that.positions);
    }

    @Override
    public int hashCode() {
        int result = Objects.hash(accountId, cashBalance, realizedPnl, peakEquity, controlState, warnEmitted);
        result = 31 * result + Arrays.hashCode(positions);
        return result;
    }

    @Override
    public String toString() {
        return "AccountPortfolioState{"
                + "accountId='" + accountId + '\''
                + ", cashBalance=" + cashBalance
                + ", realizedPnl=" + realizedPnl
                + ", peakEquity=" + peakEquity
                + ", controlState='" + controlState + '\''
                + ", warnEmitted=" + warnEmitted
                + ", positions=" + Arrays.toString(positions)
                + '}';
    }
}
