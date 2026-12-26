package com.crypto.monitor.flink.dedup;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.model.AggTradeEvent;
import com.crypto.monitor.common.model.WindowMetric;
import com.crypto.monitor.flink.pipeline.CryptoAnomalyPipeline;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class AggTradeDeduplicationTest {

    @RegisterExtension
    static final MiniClusterExtension FLINK_CLUSTER = new MiniClusterExtension(
            new MiniClusterResourceConfiguration.Builder()
                    .setNumberTaskManagers(1)
                    .setNumberSlotsPerTaskManager(2)
                    .build());

    @Test
    void dropsDuplicateAggTradeIdsPerSymbolAndExpiresOldIdsViaEventTimeTimer() throws Exception {
        AggTradeDeduplicationFunction fn = new AggTradeDeduplicationFunction(60_000L, 10_000L);
        try (KeyedOneInputStreamOperatorTestHarness<String, AggTradeEvent, AggTradeEvent> harness =
                     new KeyedOneInputStreamOperatorTestHarness<>(
                             new KeyedProcessOperator<>(fn),
                             AggTradeEvent::getSymbol,
                             BasicTypeInfo.STRING_TYPE_INFO)) {
            harness.open();

            // Active-Active collector A & B both emit BTCUSDT aggTradeId=1001, plus ETHUSDT aggTradeId=1001
            harness.processElement(trade("BTCUSDT", 1001L, "50000.00", "0.5", 10_000L), 10_000L);
            harness.processElement(trade("BTCUSDT", 1001L, "50000.00", "0.5", 10_000L), 10_000L);
            harness.processElement(trade("ETHUSDT", 1001L, "3000.00", "2.0", 10_500L), 10_500L);
            harness.processElement(trade("BTCUSDT", 1002L, "50100.00", "0.25", 11_000L), 11_000L);
            harness.processElement(trade("BTCUSDT", 1002L, "50100.00", "0.25", 11_000L), 11_000L);

            List<AggTradeEvent> emitted = harness.extractOutputValues();
            assertThat(emitted).hasSize(3);
            assertThat(emitted.stream().filter(t -> "BTCUSDT".equals(t.getSymbol())).count()).isEqualTo(2);
            assertThat(emitted.stream().filter(t -> "ETHUSDT".equals(t.getSymbol())).count()).isEqualTo(1);

            // Advance event-time watermark past dedupWindowMs + cleanupIntervalMs so id=1001 expires
            harness.getOutput().clear();
            harness.processWatermark(90_000L);

            // Re-seeing aggTradeId=1001 after eviction window is permitted (bounded state verified)
            harness.processElement(trade("BTCUSDT", 1001L, "50200.00", "0.1", 95_000L), 95_000L);
            assertThat(harness.extractOutputValues()).hasSize(1);
        }
    }

    @Test
    void pipelineDeduplicatesActiveActiveCollectorStreamsBeforeWindowAggregation() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);

        List<AggTradeEvent> duplicateInput = List.of(
                trade("BTCUSDT", 1L, "50000.00", "1.50", 10_000L),
                trade("BTCUSDT", 1L, "50000.00", "1.50", 10_000L), // duplicate from collector B
                trade("BTCUSDT", 2L, "50250.00", "0.50", 20_000L),
                trade("BTCUSDT", 2L, "50250.00", "0.50", 20_000L)  // duplicate from collector B
        );

        DataStream<AggTradeEvent> trades = env.fromData(duplicateInput)
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<AggTradeEvent>forMonotonousTimestamps()
                                .withTimestampAssigner((e, ts) -> e.getTradeTime()));

        CryptoAnomalyPipeline.PipelineOutputs outputs = CryptoAnomalyPipeline.build(
                trades,
                Duration.ofSeconds(5),
                new BigDecimal("0.01"));

        List<WindowMetric> metrics = new ArrayList<>();
        try (var it = outputs.windowMetrics().executeAndCollect()) {
            it.forEachRemaining(metrics::add);
        }

        // Sliding 1m/10s windows containing both t=10s and t=20s must see exact 2 trades and 2.00 volume
        WindowMetric fullWindow = metrics.stream()
                .filter(m -> m.getWindowStart() == 0L && m.getWindowEnd() == 60_000L)
                .findFirst()
                .orElseThrow();
        assertThat(fullWindow.getTradeCount()).isEqualTo(2L);
        assertThat(fullWindow.getVolume()).isEqualByComparingTo("2.00");
        assertThat(fullWindow.getFirstPrice()).isEqualByComparingTo("50000.00");
        assertThat(fullWindow.getLastPrice()).isEqualByComparingTo("50250.00");
    }

    private static AggTradeEvent trade(String symbol, long aggTradeId, String price, String qty, long tradeTime) {
        return new AggTradeEvent(
                symbol,
                aggTradeId,
                new BigDecimal(price),
                new BigDecimal(qty),
                tradeTime,
                false,
                false,
                tradeTime + 5L);
    }
}
