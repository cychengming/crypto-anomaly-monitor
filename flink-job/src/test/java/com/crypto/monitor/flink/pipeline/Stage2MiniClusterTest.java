package com.crypto.monitor.flink.pipeline;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.model.AggTradeEvent;
import com.crypto.monitor.common.model.PipelineHealthEvent;
import com.crypto.monitor.common.model.ThresholdAlert;
import com.crypto.monitor.common.model.WindowMetric;
import com.crypto.monitor.flink.config.JobConfig;
import com.crypto.monitor.flink.pipeline.CryptoAnomalyPipeline.PipelineOutputs;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.api.connector.source.lib.NumberSequenceSource;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

class Stage2MiniClusterTest {

    @RegisterExtension
    static final MiniClusterExtension MINI_CLUSTER = new MiniClusterExtension(
            new MiniClusterResourceConfiguration.Builder()
                    .setNumberTaskManagers(1)
                    .setNumberSlotsPerTaskManager(4)
                    .build());

    private static final ConcurrentHashMap<String, List<Object>> COLLECTED = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, AtomicBoolean> FAULT_FLAGS = new ConcurrentHashMap<>();

    @Test
    void replayDeterminismProducesIdenticalMetricsAlertsAndLateEvents() throws Exception {
        List<AggTradeEvent> fixture = loadFixture("/fixtures/sample-agg-trades.jsonl");

        RunCapture run1 = executeFixtureReplay(fixture);
        RunCapture run2 = executeFixtureReplay(fixture);

        assertThat(run1.metrics()).isNotEmpty();
        assertThat(run1.alerts()).isNotEmpty();
        assertThat(run1.healthEvents()).hasSize(1);
        assertThat(run1.healthEvents().get(0).getSymbol()).isEqualTo("BTCUSDT");
        assertThat(run1.healthEvents().get(0).getEventType()).isEqualTo("LATE_EVENT");

        assertThat(run2.metrics()).isEqualTo(run1.metrics());
        assertThat(run2.alerts()).isEqualTo(run1.alerts());
        assertThat(run2.healthEvents()).isEqualTo(run1.healthEvents());
    }

    @Test
    void checkpointAndMidSliceRestartRecoversWithoutLosingWindows(@TempDir Path checkpointDir) throws Exception {
        int totalEvents = 80;
        RunCapture baseline = executeSyntheticCheckpointRun(totalEvents, checkpointDir.resolve("baseline"), false);
        RunCapture recovered = executeSyntheticCheckpointRun(totalEvents, checkpointDir.resolve("recovered"), true);

        Map<String, WindowMetric> baselineLatestByKey = latestMetricsBySymbolAndWindowEnd(baseline.metrics());
        Map<String, WindowMetric> recoveredLatestByKey = latestMetricsByKeyVerify(recovered.metrics());

        assertThat(baselineLatestByKey).isNotEmpty();
        assertThat(recoveredLatestByKey).isEqualTo(baselineLatestByKey);

        Map<String, ThresholdAlert> baselineAlerts = latestAlertsBySymbolAndWindowEnd(baseline.alerts());
        Map<String, ThresholdAlert> recoveredAlerts = latestAlertsBySymbolAndWindowEnd(recovered.alerts());
        assertThat(baselineAlerts).isNotEmpty();
        assertThat(recoveredAlerts).isEqualTo(baselineAlerts);
    }

    @Test
    void idleSubtaskDoesNotStallActiveSymbolWindows() throws Exception {
        String runId = UUID.randomUUID().toString();
        COLLECTED.put(runId + ":metrics", new CopyOnWriteArrayList<>());

        try {
            Configuration config = new Configuration();
            config.set(PipelineOptions.GENERIC_TYPES, false);

            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(config);
            env.setParallelism(2);

            WatermarkStrategy<AggTradeEvent> watermarkStrategy = WatermarkStrategy
                    .<AggTradeEvent>forBoundedOutOfOrderness(Duration.ofSeconds(1))
                    .withTimestampAssigner((event, ts) -> event.getTradeTime())
                    .withIdleness(Duration.ofMillis(200));

            DataStream<AggTradeEvent> trades = env
                    .fromSource(new NumberSequenceSource(0, 29), WatermarkStrategy.noWatermarks(), "seq-source")
                    .setParallelism(2)
                    .flatMap(new ActiveOnlyOnSubtaskZeroMapper())
                    .setParallelism(2)
                    .assignTimestampsAndWatermarks(watermarkStrategy);

            PipelineOutputs outputs = CryptoAnomalyPipeline.build(
                    trades,
                    Duration.ofSeconds(2),
                    new BigDecimal("0.005"));

            outputs.windowMetrics().sinkTo(new CollectingSink<>(runId + ":metrics"));
            env.execute("idle-partition-test");

            List<WindowMetric> metrics = drainTyped(runId + ":metrics", WindowMetric.class);
            assertThat(metrics).isNotEmpty();
            assertThat(metrics).allMatch(m -> "BTCUSDT".equals(m.getSymbol()));
        } finally {
            COLLECTED.remove(runId + ":metrics");
        }
    }

    private static RunCapture executeFixtureReplay(List<AggTradeEvent> fixture) throws Exception {
        String runId = UUID.randomUUID().toString();
        COLLECTED.put(runId + ":metrics", new CopyOnWriteArrayList<>());
        COLLECTED.put(runId + ":alerts", new CopyOnWriteArrayList<>());
        COLLECTED.put(runId + ":health", new CopyOnWriteArrayList<>());

        try {
            Configuration config = new Configuration();
            config.set(PipelineOptions.GENERIC_TYPES, false);

            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(config);
            env.setParallelism(1);

            WatermarkStrategy<AggTradeEvent> watermarkStrategy = WatermarkStrategy
                    .<AggTradeEvent>forGenerator(ctx -> new WatermarkGenerator<>() {
                        private long maxTimestamp = Long.MIN_VALUE;

                        @Override
                        public void onEvent(AggTradeEvent event, long eventTimestamp, WatermarkOutput output) {
                            maxTimestamp = Math.max(maxTimestamp, eventTimestamp);
                            output.emitWatermark(new Watermark(maxTimestamp - 5_000L));
                        }

                        @Override
                        public void onPeriodicEmit(WatermarkOutput output) {
                            if (maxTimestamp != Long.MIN_VALUE) {
                                output.emitWatermark(new Watermark(maxTimestamp - 5_000L));
                            }
                        }
                    })
                    .withTimestampAssigner((event, ts) -> event.getTradeTime());

            DataStream<AggTradeEvent> trades = env
                    .fromData(fixture)
                    .assignTimestampsAndWatermarks(watermarkStrategy);

            PipelineOutputs outputs = CryptoAnomalyPipeline.build(
                    trades,
                    Duration.ofSeconds(5),
                    new BigDecimal("0.005"));

            outputs.windowMetrics().sinkTo(new CollectingSink<>(runId + ":metrics"));
            outputs.alerts().sinkTo(new CollectingSink<>(runId + ":alerts"));
            outputs.lateHealthEvents().sinkTo(new CollectingSink<>(runId + ":health"));

            env.execute("replay-determinism-test");

            List<WindowMetric> metrics = drainTyped(runId + ":metrics", WindowMetric.class).stream()
                    .map(Stage2MiniClusterTest::normalizeMetric)
                    .sorted(Comparator.comparing(WindowMetric::getSymbol)
                            .thenComparingLong(WindowMetric::getWindowEnd)
                            .thenComparingLong(WindowMetric::getTradeCount))
                    .toList();

            List<ThresholdAlert> alerts = drainTyped(runId + ":alerts", ThresholdAlert.class).stream()
                    .map(Stage2MiniClusterTest::normalizeAlert)
                    .sorted(Comparator.comparing(ThresholdAlert::getSymbol)
                            .thenComparingLong(ThresholdAlert::getWindowEnd)
                            .thenComparing(ThresholdAlert::getObservedValue))
                    .toList();

            List<PipelineHealthEvent> health = drainTyped(runId + ":health", PipelineHealthEvent.class).stream()
                    .sorted(Comparator.comparing(PipelineHealthEvent::getSymbol)
                            .thenComparingLong(PipelineHealthEvent::getEventTime))
                    .toList();

            return new RunCapture(metrics, alerts, health);
        } finally {
            COLLECTED.remove(runId + ":metrics");
            COLLECTED.remove(runId + ":alerts");
            COLLECTED.remove(runId + ":health");
        }
    }

    private static RunCapture executeSyntheticCheckpointRun(
            int totalEvents,
            Path checkpointDir,
            boolean injectFaultOnce) throws Exception {
        String runId = UUID.randomUUID().toString();
        COLLECTED.put(runId + ":metrics", new CopyOnWriteArrayList<>());
        COLLECTED.put(runId + ":alerts", new CopyOnWriteArrayList<>());
        FAULT_FLAGS.put(runId, new AtomicBoolean(false));

        try {
            JobConfig jobConfig = JobConfig.fromArgsAndEnv(new String[]{
                    "--parallelism=1",
                    "--checkpoint-interval-ms=100",
                    "--checkpoint-min-pause-ms=50",
                    "--checkpoint-timeout-ms=30000",
                    "--checkpoint-dir=" + checkpointDir.toUri()
            });

            Configuration flinkConfig = new Configuration();
            CryptoAnomalyPipeline.configureCheckpointing(flinkConfig, jobConfig);

            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(flinkConfig);
            env.setParallelism(1);

            WatermarkStrategy<AggTradeEvent> watermarkStrategy = WatermarkStrategy
                    .<AggTradeEvent>forBoundedOutOfOrderness(Duration.ofSeconds(1))
                    .withTimestampAssigner((event, ts) -> event.getTradeTime());

            DataStream<AggTradeEvent> trades = env
                    .fromSource(
                            new NumberSequenceSource(0, totalEvents - 1L),
                            WatermarkStrategy.noWatermarks(),
                            "checkpoint-seq-source")
                    .map(new FaultInjectingTradeMapper(runId, injectFaultOnce, totalEvents / 3))
                    .assignTimestampsAndWatermarks(watermarkStrategy);

            PipelineOutputs outputs = CryptoAnomalyPipeline.build(
                    trades,
                    Duration.ofSeconds(2),
                    new BigDecimal("0.004"));

            outputs.windowMetrics().sinkTo(new CollectingSink<>(runId + ":metrics"));
            outputs.alerts().sinkTo(new CollectingSink<>(runId + ":alerts"));

            env.execute("checkpoint-recovery-test");

            List<WindowMetric> metrics = drainTyped(runId + ":metrics", WindowMetric.class).stream()
                    .map(Stage2MiniClusterTest::normalizeMetric)
                    .toList();
            List<ThresholdAlert> alerts = drainTyped(runId + ":alerts", ThresholdAlert.class).stream()
                    .map(Stage2MiniClusterTest::normalizeAlert)
                    .toList();

            assertThat(FAULT_FLAGS.get(runId).get()).isEqualTo(injectFaultOnce);
            return new RunCapture(metrics, alerts, List.of());
        } finally {
            COLLECTED.remove(runId + ":metrics");
            COLLECTED.remove(runId + ":alerts");
            FAULT_FLAGS.remove(runId);
        }
    }

    private static Map<String, WindowMetric> latestMetricsByKeyVerify(List<WindowMetric> metrics) {
        return latestMetricsBySymbolAndWindowEnd(metrics);
    }

    private static Map<String, WindowMetric> latestMetricsBySymbolAndWindowEnd(List<WindowMetric> metrics) {
        Map<String, WindowMetric> map = new LinkedHashMap<>();
        metrics.stream()
                .sorted(Comparator.comparing(WindowMetric::getSymbol)
                        .thenComparingLong(WindowMetric::getWindowEnd)
                        .thenComparingLong(WindowMetric::getTradeCount))
                .forEach(m -> map.put(m.getSymbol() + ":" + m.getWindowEnd(), m));
        return map;
    }

    private static Map<String, ThresholdAlert> latestAlertsBySymbolAndWindowEnd(List<ThresholdAlert> alerts) {
        Map<String, ThresholdAlert> map = new LinkedHashMap<>();
        alerts.stream()
                .sorted(Comparator.comparing(ThresholdAlert::getSymbol)
                        .thenComparingLong(ThresholdAlert::getWindowEnd))
                .forEach(a -> map.put(a.getSymbol() + ":" + a.getWindowEnd(), a));
        return map;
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

    private static <T> List<T> drainTyped(String key, Class<T> type) {
        return COLLECTED.getOrDefault(key, List.of()).stream().map(type::cast).toList();
    }

    private static List<AggTradeEvent> loadFixture(String resourcePath) throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        List<AggTradeEvent> events = new ArrayList<>();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(
                Stage2MiniClusterTest.class.getResourceAsStream(resourcePath),
                StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (!line.isBlank()) {
                    events.add(mapper.readValue(line, AggTradeEvent.class));
                }
            }
        }
        return events;
    }

    private record RunCapture(
            List<WindowMetric> metrics,
            List<ThresholdAlert> alerts,
            List<PipelineHealthEvent> healthEvents) {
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

    private static final class FaultInjectingTradeMapper
            extends RichMapFunction<Long, AggTradeEvent> implements CheckpointListener {

        private static final long serialVersionUID = 1L;

        private final String runId;
        private final boolean injectFaultOnce;
        private final long minIndexBeforeFault;
        private volatile boolean checkpointCompleted;

        private FaultInjectingTradeMapper(String runId, boolean injectFaultOnce, long minIndexBeforeFault) {
            this.runId = runId;
            this.injectFaultOnce = injectFaultOnce;
            this.minIndexBeforeFault = minIndexBeforeFault;
        }

        @Override
        public void open(OpenContext openContext) {
            this.checkpointCompleted = false;
        }

        @Override
        public AggTradeEvent map(Long index) throws Exception {
            if (injectFaultOnce) {
                Thread.sleep(15L);
                if (checkpointCompleted
                        && index >= minIndexBeforeFault
                        && FAULT_FLAGS.get(runId).compareAndSet(false, true)) {
                    throw new RuntimeException("Simulated mid-slice operator failure");
                }
            }

            String symbol = (index % 2 == 0) ? "BTCUSDT" : "ETHUSDT";
            long tradeTime = 1_735_100_000_000L + index * 1_000L;
            BigDecimal basePrice = "BTCUSDT".equals(symbol) ? new BigDecimal("50000.00") : new BigDecimal("3000.00");
            BigDecimal step = BigDecimal.valueOf(index).multiply(new BigDecimal("15.00"));
            return new AggTradeEvent(
                    symbol,
                    10_000L + index,
                    basePrice.add(step),
                    new BigDecimal("0.25"),
                    tradeTime,
                    false,
                    false,
                    tradeTime + 20L);
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            this.checkpointCompleted = true;
        }
    }

    private static final class ActiveOnlyOnSubtaskZeroMapper extends RichFlatMapFunction<Long, AggTradeEvent> {

        private static final long serialVersionUID = 1L;

        @Override
        public void flatMap(Long index, Collector<AggTradeEvent> out) throws Exception {
            if (getRuntimeContext().getTaskInfo().getIndexOfThisSubtask() != 0) {
                Thread.sleep(80L);
                return;
            }
            Thread.sleep(20L);
            long tradeTime = 1_735_100_000_000L + index * 3_000L;
            out.collect(new AggTradeEvent(
                    "BTCUSDT",
                    50_000L + index,
                    new BigDecimal("50000.00").add(BigDecimal.valueOf(index)),
                    new BigDecimal("0.10"),
                    tradeTime,
                    false,
                    false,
                    tradeTime + 20L));
        }
    }
}
