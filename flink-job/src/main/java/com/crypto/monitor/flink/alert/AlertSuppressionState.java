package com.crypto.monitor.flink.alert;

import java.util.Objects;

/**
 * Keyed operator state for event-time repeat suppression per {@code (symbol, ruleName)}.
 */
public class AlertSuppressionState {

    private long lastAlertWindowEnd;
    private String lastAlertSeverity;
    private long suppressedCount;

    public AlertSuppressionState() {
    }

    public AlertSuppressionState(long lastAlertWindowEnd, String lastAlertSeverity, long suppressedCount) {
        this.lastAlertWindowEnd = lastAlertWindowEnd;
        this.lastAlertSeverity = lastAlertSeverity;
        this.suppressedCount = suppressedCount;
    }

    public long getLastAlertWindowEnd() {
        return lastAlertWindowEnd;
    }

    public void setLastAlertWindowEnd(long lastAlertWindowEnd) {
        this.lastAlertWindowEnd = lastAlertWindowEnd;
    }

    public String getLastAlertSeverity() {
        return lastAlertSeverity;
    }

    public void setLastAlertSeverity(String lastAlertSeverity) {
        this.lastAlertSeverity = lastAlertSeverity;
    }

    public long getSuppressedCount() {
        return suppressedCount;
    }

    public void setSuppressedCount(long suppressedCount) {
        this.suppressedCount = suppressedCount;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof AlertSuppressionState that)) {
            return false;
        }
        return lastAlertWindowEnd == that.lastAlertWindowEnd
                && suppressedCount == that.suppressedCount
                && Objects.equals(lastAlertSeverity, that.lastAlertSeverity);
    }

    @Override
    public int hashCode() {
        return Objects.hash(lastAlertWindowEnd, lastAlertSeverity, suppressedCount);
    }
}
