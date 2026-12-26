package com.crypto.monitor.flink.dedup;

import com.crypto.monitor.common.model.AggTradeEvent;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Per-symbol bounded event-time deduplication on {@code aggTradeId}.
 * Enables running multiple Active-Active {@code collector} replicas for A/B Binance feed
 * high availability without double-counting downstream window volume or trade counts.
 */
public class AggTradeDeduplicationFunction extends KeyedProcessFunction<String, AggTradeEvent, AggTradeEvent> {

    private static final long serialVersionUID = 1L;
    public static final long DEFAULT_DEDUP_WINDOW_MS = 600_000L;
    public static final long DEFAULT_CLEANUP_INTERVAL_MS = 60_000L;

    private final long dedupWindowMs;
    private final long cleanupIntervalMs;

    private transient MapState<Long, Long> seenTradeIds;
    private transient ValueState<Long> nextCleanupTimer;
    private transient Counter duplicateCounter;

    public AggTradeDeduplicationFunction() {
        this(DEFAULT_DEDUP_WINDOW_MS, DEFAULT_CLEANUP_INTERVAL_MS);
    }

    public AggTradeDeduplicationFunction(long dedupWindowMs, long cleanupIntervalMs) {
        if (dedupWindowMs <= 0L) {
            throw new IllegalArgumentException("dedupWindowMs must be positive");
        }
        if (cleanupIntervalMs <= 0L) {
            throw new IllegalArgumentException("cleanupIntervalMs must be positive");
        }
        this.dedupWindowMs = dedupWindowMs;
        this.cleanupIntervalMs = cleanupIntervalMs;
    }

    @Override
    public void open(OpenContext openContext) {
        this.seenTradeIds = getRuntimeContext().getMapState(
                new MapStateDescriptor<>(
                        "dedup-seen-agg-trade-ids",
                        BasicTypeInfo.LONG_TYPE_INFO,
                        BasicTypeInfo.LONG_TYPE_INFO));
        this.nextCleanupTimer = getRuntimeContext().getState(
                new ValueStateDescriptor<>("dedup-next-cleanup-timer", BasicTypeInfo.LONG_TYPE_INFO));
        this.duplicateCounter = getRuntimeContext()
                .getMetricGroup()
                .counter("duplicateAggTradesDropped");
    }

    @Override
    public void processElement(
            AggTradeEvent event,
            Context ctx,
            Collector<AggTradeEvent> out) throws Exception {
        if (event == null) {
            return;
        }
        long tradeId = event.getAggTradeId();
        if (tradeId <= 0L) {
            out.collect(event);
            return;
        }
        if (seenTradeIds.contains(tradeId)) {
            if (duplicateCounter != null) {
                duplicateCounter.inc();
            }
            return;
        }

        long tradeTime = Math.max(0L, event.getTradeTime());
        seenTradeIds.put(tradeId, tradeTime);
        out.collect(event);

        long candidateTimer = ((tradeTime / cleanupIntervalMs) + 1L) * cleanupIntervalMs + dedupWindowMs;
        Long currentTimer = nextCleanupTimer.value();
        if (currentTimer == null || candidateTimer < currentTimer) {
            ctx.timerService().registerEventTimeTimer(candidateTimer);
            nextCleanupTimer.update(candidateTimer);
        }
    }

    @Override
    public void onTimer(
            long timestamp,
            OnTimerContext ctx,
            Collector<AggTradeEvent> out) throws Exception {
        if (timestamp == Long.MAX_VALUE) {
            seenTradeIds.clear();
            nextCleanupTimer.clear();
            return;
        }

        long cutoff = timestamp - dedupWindowMs;
        List<Long> expiredKeys = new ArrayList<>();
        long minRemainingTs = Long.MAX_VALUE;
        for (Map.Entry<Long, Long> entry : seenTradeIds.entries()) {
            long tradeTs = entry.getValue();
            if (tradeTs < cutoff) {
                expiredKeys.add(entry.getKey());
            } else if (tradeTs < minRemainingTs) {
                minRemainingTs = tradeTs;
            }
        }
        for (Long key : expiredKeys) {
            seenTradeIds.remove(key);
        }

        if (minRemainingTs < Long.MAX_VALUE) {
            long nextTimer = Math.max(
                    timestamp + cleanupIntervalMs,
                    ((minRemainingTs / cleanupIntervalMs) + 1L) * cleanupIntervalMs + dedupWindowMs);
            ctx.timerService().registerEventTimeTimer(nextTimer);
            nextCleanupTimer.update(nextTimer);
        } else {
            nextCleanupTimer.clear();
        }
    }
}
