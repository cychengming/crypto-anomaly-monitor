package com.crypto.monitor.flink.alert;

import com.crypto.monitor.common.model.ThresholdAlert;
import java.util.Locale;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Event-time repeat suppression keyed by {@code (symbol, ruleName)}.
 *
 * <p>Contract:
 * <ul>
 *   <li>Cooldown is evaluated strictly in event time ({@code windowEnd - lastAlertWindowEnd < cooldownMs}).</li>
 *   <li>Same-{@code windowEnd} late re-fires pass through with {@code lateUpdated=true, shouldNotify=false}.</li>
 *   <li>Severity escalation within cooldown bypasses suppression and notifies.</li>
 * </ul>
 */
public class AlertSuppressionProcessFunction extends KeyedProcessFunction<String, ThresholdAlert, ThresholdAlert> {

    private static final long serialVersionUID = 1L;

    private final long cooldownMs;
    private transient ValueState<AlertSuppressionState> state;

    public AlertSuppressionProcessFunction(long cooldownMs) {
        if (cooldownMs < 0) {
            throw new IllegalArgumentException("cooldownMs must be non-negative");
        }
        this.cooldownMs = cooldownMs;
    }

    @Override
    public void open(OpenContext openContext) {
        this.state = getRuntimeContext().getState(
                new ValueStateDescriptor<>("alert-suppression-state", AlertSuppressionState.class));
    }

    @Override
    public void processElement(ThresholdAlert alert, Context ctx, Collector<ThresholdAlert> out) throws Exception {
        if (alert == null) {
            return;
        }
        AlertSuppressionState current = state.value();
        if (current == null) {
            state.update(new AlertSuppressionState(alert.getWindowEnd(), alert.getSeverity(), 0L));
            out.collect(copyWithFlags(alert, false, true));
            return;
        }

        long windowEnd = alert.getWindowEnd();
        long lastWindowEnd = current.getLastAlertWindowEnd();

        if (windowEnd <= lastWindowEnd) {
            if (windowEnd == lastWindowEnd
                    && severityRank(alert.getSeverity()) > severityRank(current.getLastAlertSeverity())) {
                current.setLastAlertSeverity(alert.getSeverity());
                state.update(current);
            }
            out.collect(copyWithFlags(alert, true, false));
            return;
        }

        long effectiveCooldownMs = alert.getCooldownMs() > 0 ? alert.getCooldownMs() : cooldownMs;
        long elapsedMs = windowEnd - lastWindowEnd;
        boolean escalated = severityRank(alert.getSeverity()) > severityRank(current.getLastAlertSeverity());
        if (elapsedMs >= effectiveCooldownMs || escalated) {
            state.update(new AlertSuppressionState(windowEnd, alert.getSeverity(), current.getSuppressedCount()));
            out.collect(copyWithFlags(alert, false, true));
        } else {
            current.setSuppressedCount(current.getSuppressedCount() + 1L);
            state.update(current);
        }
    }

    private static ThresholdAlert copyWithFlags(ThresholdAlert source, boolean lateUpdated, boolean shouldNotify) {
        return new ThresholdAlert(
                source.getSymbol(),
                source.getRuleName(),
                source.getRuleVersion(),
                source.getSeverity(),
                source.getEventTime(),
                source.getWindowStart(),
                source.getWindowEnd(),
                source.getObservedValue(),
                source.getThreshold(),
                source.isContainsBackfilled(),
                source.getDetectedAt(),
                lateUpdated,
                shouldNotify,
                source.getCooldownMs());
    }

    static int severityRank(String severity) {
        if (severity == null) {
            return 0;
        }
        return switch (severity.trim().toUpperCase(Locale.ROOT)) {
            case "INFO" -> 1;
            case "WARN" -> 2;
            case "CRITICAL" -> 3;
            default -> 0;
        };
    }
}
