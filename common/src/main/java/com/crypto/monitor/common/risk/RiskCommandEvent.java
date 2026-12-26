package com.crypto.monitor.common.risk;

import java.util.Objects;

/**
 * Control-plane command exchanged over Kafka {@code risk-commands}
 * (e.g. {@code CANCEL_ALL} from Flink or {@code RESET_CONTROL} from operator reset API).
 * Strict Flink POJO.
 */
public class RiskCommandEvent {

    public static final String CMD_CANCEL_ALL = "CANCEL_ALL";
    public static final String CMD_RESET_CONTROL = "RESET_CONTROL";

    private String commandId;
    private String accountId;
    private String commandType;
    private String targetControlState;
    private String reason;
    private String actor;
    private long eventTime;

    public RiskCommandEvent() {
    }

    public RiskCommandEvent(
            String commandId,
            String accountId,
            String commandType,
            String targetControlState,
            String reason,
            String actor,
            long eventTime) {
        this.commandId = commandId;
        this.accountId = accountId;
        this.commandType = commandType;
        this.targetControlState = targetControlState;
        this.reason = reason;
        this.actor = actor;
        this.eventTime = eventTime;
    }

    public String getCommandId() {
        return commandId;
    }

    public void setCommandId(String commandId) {
        this.commandId = commandId;
    }

    public String getAccountId() {
        return accountId;
    }

    public void setAccountId(String accountId) {
        this.accountId = accountId;
    }

    public String getCommandType() {
        return commandType;
    }

    public void setCommandType(String commandType) {
        this.commandType = commandType;
    }

    public String getTargetControlState() {
        return targetControlState;
    }

    public void setTargetControlState(String targetControlState) {
        this.targetControlState = targetControlState;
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
        if (!(o instanceof RiskCommandEvent that)) {
            return false;
        }
        return eventTime == that.eventTime
                && Objects.equals(commandId, that.commandId)
                && Objects.equals(accountId, that.accountId)
                && Objects.equals(commandType, that.commandType)
                && Objects.equals(targetControlState, that.targetControlState)
                && Objects.equals(reason, that.reason)
                && Objects.equals(actor, that.actor);
    }

    @Override
    public int hashCode() {
        return Objects.hash(commandId, accountId, commandType, targetControlState, reason, actor, eventTime);
    }

    @Override
    public String toString() {
        return "RiskCommandEvent{"
                + "commandId='" + commandId + '\''
                + ", accountId='" + accountId + '\''
                + ", commandType='" + commandType + '\''
                + ", targetControlState='" + targetControlState + '\''
                + ", reason='" + reason + '\''
                + ", actor='" + actor + '\''
                + ", eventTime=" + eventTime
                + '}';
    }
}
