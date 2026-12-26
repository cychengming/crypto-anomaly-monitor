package com.crypto.monitor.flink.risk;

import com.crypto.monitor.common.risk.RiskCommandEvent;
import com.crypto.monitor.common.risk.SimulatedFillEvent;
import java.util.Objects;

/**
 * Unified keyed input event for {@link PortfolioRiskProcessFunction} carrying either a
 * {@link SimulatedFillEvent} or an operator {@link RiskCommandEvent}.
 * Strict Flink POJO.
 */
public class PortfolioInputEvent {

    public static final String TYPE_FILL = "FILL";
    public static final String TYPE_COMMAND = "COMMAND";

    private String eventType;
    private String accountId;
    private SimulatedFillEvent fill;
    private RiskCommandEvent command;

    public PortfolioInputEvent() {
    }

    public PortfolioInputEvent(
            String eventType,
            String accountId,
            SimulatedFillEvent fill,
            RiskCommandEvent command) {
        this.eventType = eventType;
        this.accountId = accountId;
        this.fill = fill;
        this.command = command;
    }

    public static PortfolioInputEvent fromFill(SimulatedFillEvent fill) {
        return new PortfolioInputEvent(TYPE_FILL, fill.getAccountId(), fill, null);
    }

    public static PortfolioInputEvent fromCommand(RiskCommandEvent command) {
        return new PortfolioInputEvent(TYPE_COMMAND, command.getAccountId(), null, command);
    }

    public String getEventType() {
        return eventType;
    }

    public void setEventType(String eventType) {
        this.eventType = eventType;
    }

    public String getAccountId() {
        return accountId;
    }

    public void setAccountId(String accountId) {
        this.accountId = accountId;
    }

    public SimulatedFillEvent getFill() {
        return fill;
    }

    public void setFill(SimulatedFillEvent fill) {
        this.fill = fill;
    }

    public RiskCommandEvent getCommand() {
        return command;
    }

    public void setCommand(RiskCommandEvent command) {
        this.command = command;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof PortfolioInputEvent that)) {
            return false;
        }
        return Objects.equals(eventType, that.eventType)
                && Objects.equals(accountId, that.accountId)
                && Objects.equals(fill, that.fill)
                && Objects.equals(command, that.command);
    }

    @Override
    public int hashCode() {
        return Objects.hash(eventType, accountId, fill, command);
    }

    @Override
    public String toString() {
        return "PortfolioInputEvent{"
                + "eventType='" + eventType + '\''
                + ", accountId='" + accountId + '\''
                + ", fill=" + fill
                + ", command=" + command
                + '}';
    }
}
