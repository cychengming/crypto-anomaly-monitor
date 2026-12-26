package com.crypto.monitor.flink.metrics;

import com.crypto.monitor.common.model.AggTradeEvent;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Pass-through Flink operator logging per-subtask trade throughput, peak rate, and symbol skew
 * for Stage 5 observability without perturbing event ordering or window results.
 */
public class ThroughputAndSkewMonitor extends RichMapFunction<AggTradeEvent, AggTradeEvent> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(ThroughputAndSkewMonitor.class);
    private static final long LOG_INTERVAL_MS = 10_000L;

    private transient int subtaskIndex;
    private transient long totalTrades;
    private transient long intervalStartMs;
    private transient long intervalStartTrades;
    private transient long lastLogMs;
    private transient double peakRatePerSec;
    private transient Map<String, Long> symbolCounts;

    @Override
    public void open(OpenContext openContext) {
        this.subtaskIndex = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
        this.totalTrades = 0L;
        this.intervalStartMs = System.currentTimeMillis();
        this.intervalStartTrades = 0L;
        this.lastLogMs = this.intervalStartMs;
        this.peakRatePerSec = 0.0;
        this.symbolCounts = new HashMap<>();
    }

    @Override
    public AggTradeEvent map(AggTradeEvent event) {
        if (event == null) {
            return null;
        }
        totalTrades++;
        if (event.getSymbol() != null) {
            symbolCounts.merge(event.getSymbol(), 1L, Long::sum);
        }

        long now = System.currentTimeMillis();
        if (now - lastLogMs >= LOG_INTERVAL_MS) {
            logStats(now, false);
            lastLogMs = now;
        }
        return event;
    }

    @Override
    public void close() {
        if (totalTrades > 0) {
            logStats(System.currentTimeMillis(), true);
        }
    }

    private void logStats(long now, boolean closing) {
        long elapsedMs = Math.max(1L, now - intervalStartMs);
        long deltaTrades = totalTrades - intervalStartTrades;
        double ratePerSec = (deltaTrades * 1000.0) / elapsedMs;
        peakRatePerSec = Math.max(peakRatePerSec, ratePerSec);
        intervalStartMs = now;
        intervalStartTrades = totalTrades;

        String topSymbols = symbolCounts.entrySet().stream()
                .sorted(Map.Entry.<String, Long>comparingByValue(Comparator.reverseOrder())
                        .thenComparing(Map.Entry.comparingByKey()))
                .limit(5)
                .map(e -> e.getKey() + "=" + e.getValue())
                .collect(Collectors.joining(", "));

        LOG.info(
                "[THROUGHPUT{}] subtask={} totalTrades={} distinctSymbols={} ratePerSec={} peakRatePerSec={} topSymbols=[{}]",
                closing ? "_FINAL" : "",
                subtaskIndex,
                totalTrades,
                symbolCounts.size(),
                String.format(Locale.ROOT, "%.1f", ratePerSec),
                String.format(Locale.ROOT, "%.1f", peakRatePerSec),
                topSymbols);
    }
}
