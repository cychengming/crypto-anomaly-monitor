package com.crypto.monitor.collector.binance;

import com.crypto.monitor.collector.health.InfluxPipelineHealthReporter.HealthSink;
import com.crypto.monitor.common.model.AggTradeEvent;
import com.crypto.monitor.common.model.PipelineHealthEvent;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Monitors per-symbol {@code aggTradeId} continuity, performs watermark-safe live buffering + REST backfill
 * on short disconnects, reports unbackfilled gaps on long disconnects, and detects stale feeds.
 */
public final class TradeContinuityManager {

    private static final Logger LOG = LoggerFactory.getLogger(TradeContinuityManager.class);

    @FunctionalInterface
    public interface BackfillFetcher {
        List<AggTradeEvent> fetchRange(String symbol, long fromId, long toIdInclusive) throws Exception;
    }

    private static final class SymbolState {
        private Long lastEmittedId;
        private List<AggTradeEvent> bufferingQueue;
    }

    private final BackfillFetcher backfillFetcher;
    private final HealthSink healthSink;
    private final Consumer<AggTradeEvent> emitter;
    private final long maxBackfillGapIds;
    private final long maxBackfillDisconnectMs;

    private final Object lock = new Object();
    private final Map<String, SymbolState> symbolStates = new HashMap<>();
    private long disconnectStartedAtMs = -1L;
    private long lastOverallMessageTimeMs = -1L;
    private boolean staleReported;

    public TradeContinuityManager(
            BackfillFetcher backfillFetcher,
            HealthSink healthSink,
            Consumer<AggTradeEvent> emitter,
            long maxBackfillGapIds,
            long maxBackfillDisconnectMs) {
        this.backfillFetcher = backfillFetcher;
        this.healthSink = healthSink;
        this.emitter = emitter;
        this.maxBackfillGapIds = maxBackfillGapIds;
        this.maxBackfillDisconnectMs = maxBackfillDisconnectMs;
    }

    public void onDisconnect(long nowMs) {
        synchronized (lock) {
            if (disconnectStartedAtMs < 0) {
                disconnectStartedAtMs = nowMs;
            }
        }
    }

    public void onTrade(AggTradeEvent liveEvent) {
        if (liveEvent == null || liveEvent.getSymbol() == null) {
            return;
        }

        String symbol = liveEvent.getSymbol();
        long liveId = liveEvent.getAggTradeId();
        long gapFromId = -1L;
        long gapToId = -1L;
        boolean runBackfill = false;

        synchronized (lock) {
            lastOverallMessageTimeMs = Math.max(lastOverallMessageTimeMs, liveEvent.getCollectorReceiveTime());
            staleReported = false;

            SymbolState state = symbolStates.computeIfAbsent(symbol, k -> new SymbolState());

            // If another thread is currently fetching REST backfill for this symbol, buffer incoming live events.
            if (state.bufferingQueue != null) {
                state.bufferingQueue.add(liveEvent);
                return;
            }

            if (state.lastEmittedId == null) {
                state.lastEmittedId = liveId;
                disconnectStartedAtMs = -1L;
                emitter.accept(liveEvent);
                return;
            }

            if (liveId <= state.lastEmittedId) {
                return;
            }

            if (liveId == state.lastEmittedId + 1L) {
                state.lastEmittedId = liveId;
                disconnectStartedAtMs = -1L;
                emitter.accept(liveEvent);
                return;
            }

            gapFromId = state.lastEmittedId + 1L;
            gapToId = liveId - 1L;
            long gapSize = gapToId - gapFromId + 1L;
            long disconnectDurationMs = disconnectStartedAtMs > 0
                    ? Math.max(0L, liveEvent.getCollectorReceiveTime() - disconnectStartedAtMs)
                    : 0L;

            if (gapSize <= maxBackfillGapIds && disconnectDurationMs <= maxBackfillDisconnectMs) {
                state.bufferingQueue = new ArrayList<>();
                state.bufferingQueue.add(liveEvent);
                runBackfill = true;
            } else {
                LOG.warn(
                        "Long gap detected for {} [{}, {}] (size={}, disconnectMs={}); recording pipeline_health gap",
                        symbol,
                        gapFromId,
                        gapToId,
                        gapSize,
                        disconnectDurationMs);
                healthSink.report(new PipelineHealthEvent(
                        symbol,
                        "GAP",
                        "collector",
                        liveEvent.getTradeTime(),
                        gapFromId,
                        gapToId,
                        null,
                        null,
                        disconnectDurationMs));
                state.lastEmittedId = liveId;
                disconnectStartedAtMs = -1L;
                emitter.accept(liveEvent);
                return;
            }
        }

        if (runBackfill) {
            completeShortGapBackfill(symbol, gapFromId, gapToId, liveEvent.getTradeTime());
        }
    }

    private void completeShortGapBackfill(String symbol, long gapFromId, long gapToId, long fallbackEventTime) {
        List<AggTradeEvent> backfilled = List.of();
        Exception fetchError = null;
        try {
            backfilled = backfillFetcher.fetchRange(symbol, gapFromId, gapToId);
        } catch (Exception e) {
            fetchError = e;
        }

        synchronized (lock) {
            SymbolState state = symbolStates.get(symbol);
            List<AggTradeEvent> buffered = state.bufferingQueue != null ? state.bufferingQueue : List.of();
            state.bufferingQueue = null;
            disconnectStartedAtMs = -1L;

            if (fetchError != null) {
                LOG.warn(
                        "REST backfill failed for {} [{}, {}]: {}; recording gap and draining {} buffered live events",
                        symbol,
                        gapFromId,
                        gapToId,
                        fetchError.toString(),
                        buffered.size());
                healthSink.report(new PipelineHealthEvent(
                        symbol,
                        "GAP",
                        "collector",
                        fallbackEventTime,
                        gapFromId,
                        gapToId,
                        null,
                        null,
                        null));
            } else {
                List<AggTradeEvent> sortedBackfill = new ArrayList<>(backfilled);
                sortedBackfill.sort(Comparator.comparingLong(AggTradeEvent::getAggTradeId));

                long expectedNext = state.lastEmittedId + 1L;
                for (AggTradeEvent item : sortedBackfill) {
                    long id = item.getAggTradeId();
                    if (id <= state.lastEmittedId || id > gapToId) {
                        continue;
                    }
                    if (id > expectedNext) {
                        healthSink.report(new PipelineHealthEvent(
                                symbol,
                                "GAP",
                                "collector",
                                item.getTradeTime(),
                                expectedNext,
                                id - 1L,
                                null,
                                null,
                                null));
                    }
                    emitter.accept(item);
                    state.lastEmittedId = id;
                    expectedNext = id + 1L;
                }

                if (expectedNext <= gapToId) {
                    healthSink.report(new PipelineHealthEvent(
                            symbol,
                            "GAP",
                            "collector",
                            fallbackEventTime,
                            expectedNext,
                            gapToId,
                            null,
                            null,
                            null));
                }
            }

            List<AggTradeEvent> sortedBuffered = new ArrayList<>(buffered);
            sortedBuffered.sort(Comparator.comparingLong(AggTradeEvent::getAggTradeId));
            for (AggTradeEvent bufferedEvent : sortedBuffered) {
                long id = bufferedEvent.getAggTradeId();
                if (id <= state.lastEmittedId) {
                    continue;
                }
                emitter.accept(bufferedEvent);
                state.lastEmittedId = id;
            }
        }
    }

    public void checkStaleFeed(long nowMs, long staleThresholdMs) {
        if (staleThresholdMs <= 0) {
            return;
        }
        synchronized (lock) {
            if (lastOverallMessageTimeMs <= 0) {
                return;
            }
            long silentMs = nowMs - lastOverallMessageTimeMs;
            if (silentMs > staleThresholdMs && !staleReported) {
                staleReported = true;
                healthSink.report(new PipelineHealthEvent(
                        "ALL",
                        "STALE_FEED",
                        "collector",
                        nowMs,
                        null,
                        null,
                        null,
                        null,
                        silentMs));
            }
        }
    }
}
