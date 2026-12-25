package com.crypto.monitor.flink.window;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.model.AggTradeEvent;
import com.crypto.monitor.common.model.WindowMetric;
import com.crypto.monitor.flink.pipeline.CryptoAnomalyPipeline;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import org.apache.flink.api.common.state.AggregatingStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.api.java.typeutils.TypeExtractor;
import org.apache.flink.api.common.serialization.SerializerConfigImpl;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.triggers.EventTimeTrigger;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.streaming.runtime.operators.windowing.WindowOperator;
import org.apache.flink.streaming.runtime.operators.windowing.functions.InternalSingleValueProcessWindowFunction;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

class SlidingWindowOperatorHarnessTest {

    @Test
    void handlesOutOfOrderOrderingAllowedLatenessReFireAndSideOutputRouting() throws Exception {
        SerializerConfigImpl serializerConfig = new SerializerConfigImpl();
        serializerConfig.setGenericTypes(false);
        TypeSerializer<TradeWindowAccumulator> accSerializer =
                TypeExtractor.getForClass(TradeWindowAccumulator.class).createSerializer(serializerConfig);

        TradeWindowAggregateFunction aggFn = new TradeWindowAggregateFunction();
        WindowMetricProcessFunction processFn = new WindowMetricProcessFunction();

        WindowOperator<String, AggTradeEvent, TradeWindowAccumulator, WindowMetric, TimeWindow> operator =
                new WindowOperator<>(
                        SlidingEventTimeWindows.of(Duration.ofMinutes(1), Duration.ofSeconds(10)),
                        new TimeWindow.Serializer(),
                        AggTradeEvent::getSymbol,
                        StringSerializer.INSTANCE,
                        new AggregatingStateDescriptor<>("window-contents", aggFn, accSerializer),
                        new InternalSingleValueProcessWindowFunction<>(processFn),
                        EventTimeTrigger.create(),
                        Duration.ofSeconds(5).toMillis(),
                        CryptoAnomalyPipeline.LATE_TRADES_TAG);

        try (KeyedOneInputStreamOperatorTestHarness<String, AggTradeEvent, WindowMetric> harness =
                     new KeyedOneInputStreamOperatorTestHarness<>(
                             operator,
                             AggTradeEvent::getSymbol,
                             BasicTypeInfo.STRING_TYPE_INFO)) {
            harness.open();

            // Window [0, 60_000) fires at watermark >= 60_000 and purges at watermark >= 65_000 (allowedLateness=5s).
            // Send out-of-order trades + same-timestamp aggTradeId tie:
            harness.processElement(trade("BTCUSDT", 102L, "101.00", "1.0", 20_000L, false), 20_000L);
            harness.processElement(trade("BTCUSDT", 103L, "105.00", "1.0", 20_000L, false), 20_000L);
            harness.processElement(trade("BTCUSDT", 101L, "100.00", "2.0", 12_000L, false), 12_000L);

            // Advance watermark past [0, 60_000) but before 65_000 (allowedLateness still active)
            harness.processWatermark(61_000L);

            List<WindowMetric> initial = extractMetricsForWindowEnd(harness, 60_000L);
            assertThat(initial).hasSize(1);
            assertThat(initial.get(0).getFirstPrice()).isEqualByComparingTo("100.00");
            assertThat(initial.get(0).getLastPrice()).isEqualByComparingTo("105.00");
            assertThat(initial.get(0).getTradeCount()).isEqualTo(3L);
            assertThat(initial.get(0).isContainsBackfilled()).isFalse();
            assertThat(harness.getSideOutput(CryptoAnomalyPipeline.LATE_TRADES_TAG)).isNullOrEmpty();

            // Late backfilled trade for window [0, 60_000) arrives while watermark=61_000 (< 65_000):
            // Must re-fire [0, 60_000) with updated firstPrice and containsBackfilled=true, NOT side output.
            harness.getOutput().clear();
            harness.processElement(trade("BTCUSDT", 100L, "99.00", "1.0", 10_000L, true), 10_000L);

            List<WindowMetric> refired = extractMetricsForWindowEnd(harness, 60_000L);
            assertThat(refired).hasSize(1);
            assertThat(refired.get(0).getFirstPrice()).isEqualByComparingTo("99.00");
            assertThat(refired.get(0).getTradeCount()).isEqualTo(4L);
            assertThat(refired.get(0).isContainsBackfilled()).isTrue();
            assertThat(harness.getSideOutput(CryptoAnomalyPipeline.LATE_TRADES_TAG)).isNullOrEmpty();

            // Advance watermark past 65_000 so window [0, 60_000) is purged
            harness.processWatermark(66_000L);
            harness.getOutput().clear();

            // Truly late trade for [0, 60_000) (tradeTime=55_000 belongs to [0,60_000) and [10_000,70_000)):
            // Window [0, 60_000) (and any window ending <= 61_000) is purged, Wait: 55_000 also falls into
            // [10_000,70_000)... so use tradeTime=5_000 which ONLY belongs to [0,60_000)!
            AggTradeEvent dropped = trade("BTCUSDT", 99L, "95.00", "0.5", 5_000L, false);
            harness.processElement(dropped, 5_000L);

            assertThat(extractMetricsForWindowEnd(harness, 60_000L)).isEmpty();
            assertThat(harness.getSideOutput(CryptoAnomalyPipeline.LATE_TRADES_TAG))
                    .extracting(StreamRecord::getValue)
                    .containsExactly(dropped);
        }
    }

    private static List<WindowMetric> extractMetricsForWindowEnd(
            KeyedOneInputStreamOperatorTestHarness<String, AggTradeEvent, WindowMetric> harness,
            long windowEnd) {
        return harness.extractOutputValues().stream()
                .filter(m -> m.getWindowEnd() == windowEnd)
                .toList();
    }

    private static AggTradeEvent trade(
            String symbol, long id, String price, String qty, long tradeTime, boolean backfilled) {
        return new AggTradeEvent(
                symbol,
                id,
                new BigDecimal(price),
                new BigDecimal(qty),
                tradeTime,
                false,
                backfilled,
                tradeTime + 25L);
    }
}
