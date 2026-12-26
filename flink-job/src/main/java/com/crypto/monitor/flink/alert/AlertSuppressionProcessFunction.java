package com.crypto.monitor.flink.alert;

import com.crypto.monitor.common.model.ThresholdAlert;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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
    private static final Logger LOG = LoggerFactory.getLogger(AlertSuppressionProcessFunction.class);
    private static final long SUMMARY_INTERVAL_MS = 10_000L;

    private final long cooldownMs;
    private transient int subtaskIndex;
    private transient ValueState<AlertSuppressionState> state;
    private transient long preCount;
    private transient long postCount;
    private transient long lateUpdateCount;
    private transient long lastSummaryMs;
    private transient Map<String, long[]> byRuleCounts;

    public AlertSuppressionProcessFunction(long cooldownMs) {
        if (cooldownMs < 0) {
            throw new IllegalArgumentException("cooldownMs must be non-negative");
        }
        this.cooldownMs = cooldownMs;
    }

    @Override
    public void open(OpenContext openContext) {
        this.subtaskIndex = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
        this.state = getRuntimeContext().getState(
                new ValueStateDescriptor<>("alert-suppression-state", AlertSuppressionState.class));
        this.preCount = 0L;
        this.postCount = 0L;
        this.lateUpdateCount = 0L;
        this.lastSummaryMs = System.currentTimeMillis();
        this.byRuleCounts = new HashMap<>();
    }

    @Override
    public void processElement(ThresholdAlert alert, Context ctx, Collector<ThresholdAlert> out) throws Exception {
        if (alert == null) {
            return;
        }
        preCount++;
        String ruleName = alert.getRuleName() != null ? alert.getRuleName() : "UNKNOWN";
        long[] ruleCounters = byRuleCounts.computeIfAbsent(ruleName, ignored -> new long[3]);
        ruleCounters[0]++;

        AlertSuppressionState current = state.value();
        if (current == null) {
            state.update(new AlertSuppressionState(alert.getWindowEnd(), alert.getSeverity(), 0L));
            postCount++;
            ruleCounters[1]++;
            out.collect(copyWithFlags(alert, false, true));
            maybeLogSummary();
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
            lateUpdateCount++;
            postCount++;
            ruleCounters[1]++;
            ruleCounters[2]++;
            out.collect(copyWithFlags(alert, true, false));
            maybeLogSummary();
            return;
        }

        long effectiveCooldownMs = alert.getCooldownMs() > 0 ? alert.getCooldownMs() : cooldownMs;
        long elapsedMs = windowEnd - lastWindowEnd;
        boolean escalated = severityRank(alert.getSeverity()) > severityRank(current.getLastAlertSeverity());
        if (elapsedMs >= effectiveCooldownMs || escalated) {
            state.update(new AlertSuppressionState(windowEnd, alert.getSeverity(), current.getSuppressedCount()));
            postCount++;
            ruleCounters[1]++;
            out.collect(copyWithFlags(alert, false, true));
        } else {
            current.setSuppressedCount(current.getSuppressedCount() + 1L);
            state.update(current);
        }
        maybeLogSummary();
    }

    @Override
    public void close() {
        if (preCount > 0) {
            logSummary(true);
        }
    }

    private void maybeLogSummary() {
        long now = System.currentTimeMillis();
        if ((now - lastSummaryMs) >= SUMMARY_INTERVAL_MS || preCount == 1 || preCount % 10 == 0) {
            logSummary(false);
            lastSummaryMs = now;
        }
    }

    private void logSummary(boolean closing) {
        String breakdown = byRuleCounts.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .map(e -> e.getKey() + "(pre=" + e.getValue()[0]
                        + ",post=" + e.getValue()[1]
                        + ",late=" + e.getValue()[2] + ")")
                .collect(Collectors.joining(", "));
        LOG.info(
                "[ALERT_SUPPRESSION{}] subtask={} pre={} post={} suppressed={} lateUpdates={} byRule=[{}]",
                closing ? "_FINAL" : "",
                subtaskIndex,
                preCount,
                postCount,
                Math.max(0L, preCount - postCount),
                lateUpdateCount,
                breakdown);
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
                source.getCooldownMs(),
                source.getWindowTriggerTime());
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
