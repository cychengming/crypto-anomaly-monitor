package com.crypto.monitor.flink.pipeline;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.model.AggTradeEvent;
import com.crypto.monitor.common.model.RuleDefinition;
import com.crypto.monitor.common.model.SymbolFeatureSnapshot;
import com.crypto.monitor.common.model.ThresholdAlert;
import com.crypto.monitor.common.model.WindowMetric;
import com.crypto.monitor.flink.pipeline.CryptoAnomalyPipeline.PipelineOutputs;
import com.crypto.monitor.flink.rules.StaticRuleSnapshotLoader;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class Stage4MiniClusterTest {

    @RegisterExtension
    static final MiniClusterExtension MINI_CLUSTER = new MiniClusterExtension(
            new MiniClusterResourceConfiguration.Builder()
                    .setNumberTaskManagers(1)
                    .setNumberSlotsPerTaskManager(4)
                    .build());

    private static final ConcurrentHashMap<String, List<Object>> COLLECTED = new ConcurrentHashMap<>();

    @Test
    void pinnedRuleVersionReplayRemainsDeterministicAcrossAdaptiveRules() throws Exception {
        List<AggTradeEvent> trades = buildMultiMinuteTrades();

        RuleDefinition conflictingLiveRule = new RuleDefinition(
                "*:FIXED_PRICE_MOVE_1M",
                "*",
                RuleDefinition.FIXED_PRICE_MOVE_1M,
                99,
                true,
                new BigDecimal("0.0001"),
                5_000L,
                1_735_100_000_000L);

        RunCapture run1 = executeReplay(trades, List.of(conflictingLiveRule), 1);
        RunCapture run2 = executeReplay(trades, List.of(), 1);

        assertThat(run1.snapshots()).isNotEmpty();
        assertThat(run1.snapshots()).anyMatch(s -> s.getPriceChange5m() != null && s.getVolumeBaselineMean() != null);
        assertThat(run1.alerts()).isNotEmpty();
        assertThat(run1.alerts()).allMatch(a -> a.getRuleVersion() == 1);

        assertThat(run2.metrics()).isEqualTo(run1.metrics());
        assertThat(run2.snapshots()).isEqualTo(run1.snapshots());
        assertThat(run2.alerts()).isEqualTo(run1.alerts());
    }

    private static RunCapture executeReplay(
            List<AggTradeEvent> tradeData,
            List<RuleDefinition> ruleData,
            int pinnedRuleVersion) throws Exception {
        String runId = UUID.randomUUID().toString();
        COLLECTED.put(runId + ":metrics", new CopyOnWriteArrayList<>());
        COLLECTED.put(runId + ":snapshots", new CopyOnWriteArrayList<>());
        COLLECTED.put(runId + ":alerts", new CopyOnWriteArrayList<>());

        try {
            Configuration config = new Configuration();
            config.set(PipelineOptions.GENERIC_TYPES, false);

            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(config);
            env.setParallelism(1);

            WatermarkStrategy<AggTradeEvent> watermarkStrategy = WatermarkStrategy
                    .<AggTradeEvent>forGenerator(ctx -> new WatermarkGenerator<>() {
                        private long maxTs = Long.MIN_VALUE;

                        @Override
                        public void onEvent(AggTradeEvent event, long eventTimestamp, WatermarkOutput output) {
                            maxTs = Math.max(maxTs, eventTimestamp);
                            output.emitWatermark(new Watermark(maxTs - 2_000L));
                        }

                        @Override
                        public void onPeriodicEmit(WatermarkOutput output) {
                            if (maxTs != Long.MIN_VALUE) {
                                output.emitWatermark(new Watermark(maxTs - 2_000L));
                            }
                        }
                    })
                    .withTimestampAssigner((event, ts) -> event.getTradeTime());

            DataStream<AggTradeEvent> trades = env
                    .fromData(tradeData)
                    .assignTimestampsAndWatermarks(watermarkStrategy);

            DataStream<RuleDefinition> rules = ruleData.isEmpty()
                    ? CryptoAnomalyPipeline.emptyRuleStream(trades)
                    : env.fromData(ruleData);

            Map<String, RuleDefinition> initialRules = StaticRuleSnapshotLoader.defaultAllRules(
                    new BigDecimal("0.015"),
                    new BigDecimal("3.0"),
                    new BigDecimal("3.0"),
                    new BigDecimal("0.010"),
                    60_000L);

            PipelineOutputs outputs = CryptoAnomalyPipeline.build(
                    trades,
                    rules,
                    Duration.ofSeconds(2),
                    Duration.ofSeconds(60),
                    5,
                    60,
                    new StaticRuleSnapshotLoader(initialRules),
                    pinnedRuleVersion);

            outputs.windowMetrics().sinkTo(new CollectingSink<>(runId + ":metrics"));
            outputs.featureSnapshots().sinkTo(new CollectingSink<>(runId + ":snapshots"));
            outputs.alerts().sinkTo(new CollectingSink<>(runId + ":alerts"));

            env.execute("stage4-pinned-replay-test");

            List<WindowMetric> metrics = drain(runId + ":metrics", WindowMetric.class).stream()
                    .map(Stage4MiniClusterTest::normalizeMetric)
                    .sorted(Comparator.comparing(WindowMetric::getSymbol)
                            .thenComparingLong(WindowMetric::getWindowEnd))
                    .toList();

            List<SymbolFeatureSnapshot> snapshots = drain(runId + ":snapshots", SymbolFeatureSnapshot.class).stream()
                    .sorted(Comparator.comparing(SymbolFeatureSnapshot::getSymbol)
                            .thenComparingLong(SymbolFeatureSnapshot::getEventTime))
                    .toList();

            List<ThresholdAlert> alerts = drain(runId + ":alerts", ThresholdAlert.class).stream()
                    .map(Stage4MiniClusterTest::normalizeAlert)
                    .sorted(Comparator.comparing(ThresholdAlert::getSymbol)
                            .thenComparing(ThresholdAlert::getRuleName)
                            .thenComparingLong(ThresholdAlert::getWindowEnd))
                    .toList();

            return new RunCapture(metrics, snapshots, alerts);
        } finally {
            COLLECTED.remove(runId + ":metrics");
            COLLECTED.remove(runId + ":snapshots");
            COLLECTED.remove(runId + ":alerts");
        }
    }

    private static List<AggTradeEvent> buildMultiMinuteTrades() {
        List<AggTradeEvent> events = new ArrayList<>();
        long baseMinute = 1_735_100_040_000L;
        long id = 1L;
        for (int minute = 0; minute < 8; minute++) {
            long startMs = baseMinute + minute * 60_000L;
            double price = (minute < 7) ? 100.0 + (minute % 2 == 0 ? 0.2 : -0.1) : 103.5;
            double qty = (minute < 7) ? 1.0 : 8.0;
            for (int tick = 0; tick < 6; tick++) {
                long ts = startMs + tick * 10_000L + 500L;
                events.add(new AggTradeEvent(
                        "BTCUSDT",
                        id++,
                        BigDecimal.valueOf(price + (tick == 5 && minute == 7 ? 2.5 : 0.0)),
                        BigDecimal.valueOf(qty),
                        ts,
                        false,
                        false,
                        ts + 20L));
            }
        }
        return events;
    }

    private static <T> List<T> drain(String key, Class<T> type) {
        return COLLECTED.getOrDefault(key, List.of()).stream().map(type::cast).toList();
    }

    private static WindowMetric normalizeMetric(WindowMetric m) {
        return new WindowMetric(
                m.getSymbol(),
                m.getWindowSize(),
                m.getWindowStart(),
                m.getWindowEnd(),
                0L,
                m.getFirstPrice(),
                m.getLastPrice(),
                m.getHigh(),
                m.getLow(),
                m.getVolume(),
                m.getTurnover(),
                m.getTradeCount(),
                m.getPriceChange(),
                m.getVwap(),
                m.isContainsBackfilled());
    }

    private static ThresholdAlert normalizeAlert(ThresholdAlert a) {
        return new ThresholdAlert(
                a.getSymbol(),
                a.getRuleName(),
                a.getRuleVersion(),
                a.getSeverity(),
                a.getEventTime(),
                a.getWindowStart(),
                a.getWindowEnd(),
                a.getObservedValue(),
                a.getThreshold(),
                a.isContainsBackfilled(),
                0L,
                a.isLateUpdated(),
                a.isShouldNotify(),
                a.getCooldownMs(),
                0L);
    }

    private record RunCapture(
            List<WindowMetric> metrics,
            List<SymbolFeatureSnapshot> snapshots,
            List<ThresholdAlert> alerts) {
    }

    private static final class CollectingSink<T> implements Sink<T> {

        private static final long serialVersionUID = 1L;
        private final String key;

        private CollectingSink(String key) {
            this.key = key;
        }

        @Override
        public SinkWriter<T> createWriter(WriterInitContext context) {
            return new SinkWriter<>() {
                @Override
                public void write(T element, Context ctx) {
                    COLLECTED.get(key).add(element);
                }

                @Override
                public void flush(boolean endOfInput) {
                }

                @Override
                public void close() {
                }
            };
        }
    }
}
