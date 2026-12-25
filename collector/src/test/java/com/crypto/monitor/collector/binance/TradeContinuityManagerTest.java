package com.crypto.monitor.collector.binance;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.model.AggTradeEvent;
import com.crypto.monitor.common.model.PipelineHealthEvent;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class TradeContinuityManagerTest {

    @Test
    void deduplicatesAndBackfillsShortGapWhileBufferingConcurrentLiveTrades() throws Exception {
        List<AggTradeEvent> emitted = Collections.synchronizedList(new ArrayList<>());
        List<PipelineHealthEvent> healthEvents = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch fetchStarted = new CountDownLatch(1);
        CountDownLatch allowFetchReturn = new CountDownLatch(1);

        TradeContinuityManager manager = new TradeContinuityManager(
                (symbol, fromId, toId) -> {
                    fetchStarted.countDown();
                    allowFetchReturn.await(5, TimeUnit.SECONDS);
                    return List.of(
                            trade(symbol, 102L, true, 1002L),
                            trade(symbol, 103L, true, 1003L));
                },
                healthEvents::add,
                emitted::add,
                100L,
                60_000L);

        manager.onTrade(trade("BTCUSDT", 101L, false, 1001L));
        // Duplicate/older ID ignored
        manager.onTrade(trade("BTCUSDT", 101L, false, 1001L));

        // Short disconnect gap: 102..103 missing when 104 arrives
        manager.onDisconnect(1002L);
        Thread gapThread = new Thread(() -> manager.onTrade(trade("BTCUSDT", 104L, false, 1004L)));
        gapThread.start();
        assertThat(fetchStarted.await(5, TimeUnit.SECONDS)).isTrue();

        // While REST backfill is in flight, live trade 105 arrives (plus duplicate 103) and gets buffered
        manager.onTrade(trade("BTCUSDT", 103L, false, 1003L));
        manager.onTrade(trade("BTCUSDT", 105L, false, 1005L));
        allowFetchReturn.countDown();
        gapThread.join(5_000);

        assertThat(healthEvents).isEmpty();
        assertThat(emitted).extracting(AggTradeEvent::getAggTradeId)
                .containsExactly(101L, 102L, 103L, 104L, 105L);
        assertThat(emitted).extracting(AggTradeEvent::isBackfilled)
                .containsExactly(false, true, true, false, false);
    }

    @Test
    void recordsGapWithoutBackfillWhenGapExceedsThresholdAndDetectsStaleFeed() {
        List<AggTradeEvent> emitted = new ArrayList<>();
        List<PipelineHealthEvent> healthEvents = new ArrayList<>();
        AtomicInteger restCalls = new AtomicInteger(0);

        TradeContinuityManager manager = new TradeContinuityManager(
                (symbol, fromId, toId) -> {
                    restCalls.incrementAndGet();
                    return List.of();
                },
                healthEvents::add,
                emitted::add,
                10L,
                60_000L);

        manager.onTrade(trade("ETHUSDT", 100L, false, 10_000L));
        manager.onDisconnect(11_000L);
        // Gap size 50 > maxBackfillGapIds 10 -> skips REST and emits GAP
        manager.onTrade(trade("ETHUSDT", 151L, false, 12_000L));

        assertThat(restCalls.get()).isZero();
        assertThat(emitted).extracting(AggTradeEvent::getAggTradeId).containsExactly(100L, 151L);
        assertThat(healthEvents).hasSize(1);
        assertThat(healthEvents.get(0).getEventType()).isEqualTo("GAP");
        assertThat(healthEvents.get(0).getGapFromId()).isEqualTo(101L);
        assertThat(healthEvents.get(0).getGapToId()).isEqualTo(150L);

        // Stale feed check emits once per silent period
        manager.checkStaleFeed(50_000L, 30_000L);
        manager.checkStaleFeed(55_000L, 30_000L);
        assertThat(healthEvents).hasSize(2);
        assertThat(healthEvents.get(1).getEventType()).isEqualTo("STALE_FEED");
        assertThat(healthEvents.get(1).getStaleMs()).isEqualTo(37_980L);
    }

    @Test
    void fallsBackToGapHealthEventWhenRestBackfillThrows() {
        List<AggTradeEvent> emitted = new ArrayList<>();
        List<PipelineHealthEvent> healthEvents = new ArrayList<>();

        TradeContinuityManager manager = new TradeContinuityManager(
                (symbol, fromId, toId) -> {
                    throw new RuntimeException("REST rate limit");
                },
                healthEvents::add,
                emitted::add,
                100L,
                60_000L);

        manager.onTrade(trade("BTCUSDT", 200L, false, 1000L));
        manager.onTrade(trade("BTCUSDT", 203L, false, 1005L));

        assertThat(emitted).extracting(AggTradeEvent::getAggTradeId).containsExactly(200L, 203L);
        assertThat(healthEvents).hasSize(1);
        assertThat(healthEvents.get(0).getEventType()).isEqualTo("GAP");
        assertThat(healthEvents.get(0).getGapFromId()).isEqualTo(201L);
        assertThat(healthEvents.get(0).getGapToId()).isEqualTo(202L);
    }

    private static AggTradeEvent trade(String symbol, long id, boolean backfilled, long tradeTime) {
        return new AggTradeEvent(
                symbol,
                id,
                new BigDecimal("50000.00"),
                new BigDecimal("0.10"),
                tradeTime,
                false,
                backfilled,
                tradeTime + 20L);
    }
}
