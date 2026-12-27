package com.crypto.monitor.flink.ml;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

import com.crypto.monitor.common.model.AggTradeEvent;
import com.crypto.monitor.common.model.MlAnomalyScoreEvent;
import com.crypto.monitor.common.model.RuleDefinition;
import com.crypto.monitor.common.model.SymbolFeatureSnapshot;
import com.crypto.monitor.common.model.ThresholdAlert;
import com.crypto.monitor.flink.pipeline.CryptoAnomalyPipeline;
import com.crypto.monitor.flink.pipeline.CryptoAnomalyPipeline.PipelineOutputs;
import com.crypto.monitor.flink.rules.StaticRuleSnapshotLoader;
import com.crypto.monitor.flink.sink.InfluxLineProtocolEncoder;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class OnnxAnomalyParityAndHarnessTest {

    @RegisterExtension
    static final MiniClusterExtension MINI_CLUSTER = new MiniClusterExtension(
            new MiniClusterResourceConfiguration.Builder()
                    .setNumberTaskManagers(1)
                    .setNumberSlotsPerTaskManager(4)
                    .build());

    private static final ConcurrentHashMap<String, List<Object>> COLLECTED = new ConcurrentHashMap<>();

    @Test
    void javaOnnxRuntimeMatchesPythonGoldenVectorsWithin1e5() throws Exception {
        try (OnnxIsolationForestScorer scorer = OnnxIsolationForestScorer.load(null, null, null)) {
            OnnxModelMetadata metadata = scorer.getMetadata();
            assertThat(metadata.getFeatureNames()).isEqualTo(OnnxModelMetadata.EXPECTED_FEATURE_NAMES);
            assertThat(metadata.getGoldenVectors()).hasSizeGreaterThanOrEqualTo(5);

            double maxNormalScore = Double.NEGATIVE_INFINITY;
            double minAnomalyScore = Double.POSITIVE_INFINITY;

            for (OnnxModelMetadata.GoldenVector gv : metadata.getGoldenVectors()) {
                float[] features = new float[gv.getFeatures().size()];
                for (int i = 0; i < features.length; i++) {
                    features[i] = gv.getFeatures().get(i).floatValue();
                }

                OnnxIsolationForestScorer.ScoreResult result = scorer.score(features);
                assertThat(result.rawScore())
                        .as("rawScore parity for golden vector %s", gv.getName())
                        .isCloseTo(gv.getExpectedRawScore(), within(1e-5));
                assertThat(result.anomalyScore())
                        .as("anomalyScore parity for golden vector %s", gv.getName())
                        .isCloseTo(gv.getExpectedAnomalyScore(), within(1e-5));
                assertThat(result.severity())
                        .as("severity parity for golden vector %s", gv.getName())
                        .isEqualTo(gv.getExpectedSeverity());

                if (gv.getName().startsWith("normal_")) {
                    maxNormalScore = Math.max(maxNormalScore, result.anomalyScore());
                } else if (gv.getName().startsWith("anomaly_")) {
                    minAnomalyScore = Math.min(minAnomalyScore, result.anomalyScore());
                }
            }

            assertThat(minAnomalyScore).isGreaterThan(maxNormalScore);
        }
    }

    @Test
    void metadataValidationRejectsSwappedOrMissingFeatures() {
        OnnxModelMetadata bad = new OnnxModelMetadata();
        bad.setModelName("market-anomaly-iforest");
        bad.setModelVersion("v1");
        bad.setInputName("features");
        bad.setScoreOutputName("scores");
        bad.setScoreDirection("NEGATE_RAW");
        bad.setWarnThreshold(0.05);
        bad.setCriticalThreshold(0.12);
        bad.setFeatureNames(List.of(
                "priceChange1m",
                "priceChange15m",
                "priceChange5m",
                "highLowSpread",
                "vwapDeviation",
                "log1pVolumeRatio",
                "log1pTradeCountRatio"));

        assertThatThrownBy(bad::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("featureNames mismatch");
    }

    @Test
    void operatorHarnessHandlesWarmupAlertingEnrichmentAndKillSwitch() throws Exception {
        OnnxAnomalyScoringFunction enabledFn = new OnnxAnomalyScoringFunction(
                true, "", null, null, 60_000L);
        try (KeyedOneInputStreamOperatorTestHarness<String, SymbolFeatureSnapshot, MlAnomalyScoreEvent> harness =
                     ProcessFunctionTestHarnesses.forKeyedProcessFunction(
                             enabledFn, SymbolFeatureSnapshot::getSymbol, Types.STRING)) {
            harness.open();

            // Incomplete warmup snapshot (no baselines): forwarded to Redis, zero ML scores/alerts
            SymbolFeatureSnapshot warmingUp = new SymbolFeatureSnapshot(
                    "BTCUSDT", 1_735_100_060_000L,
                    new BigDecimal("96000.00"), new BigDecimal("0.0002"),
                    null, null,
                    new BigDecimal("20.0"), null,
                    new BigDecimal("96000.00"), 1200L);
            warmingUp.setWindowStart(1_735_100_000_000L);
            warmingUp.setHighLowSpread(new BigDecimal("0.0008"));

            harness.processElement(warmingUp, 1_735_100_060_000L);
            assertThat(harness.extractOutputValues()).isEmpty();
            assertThat(harness.getSideOutput(OnnxAnomalyScoringFunction.ML_ALERT_TAG)).isNullOrEmpty();
            assertThat(harness.getSideOutput(OnnxAnomalyScoringFunction.ENRICHED_SNAPSHOT_TAG)).hasSize(1);

            // Anomalous warmed-up flash crash + volume surge snapshot
            SymbolFeatureSnapshot flashCrash = new SymbolFeatureSnapshot(
                    "BTCUSDT", 1_735_100_420_000L,
                    new BigDecimal("91200.00"), new BigDecimal("-0.0480"),
                    new BigDecimal("-0.0620"), new BigDecimal("-0.0750"),
                    new BigDecimal("300.0"), new BigDecimal("20.0"),
                    new BigDecimal("93538.46"), 13000L);
            flashCrash.setWindowStart(1_735_100_360_000L);
            flashCrash.setHighLowSpread(new BigDecimal("0.0580"));
            flashCrash.setTradeCountBaselineMean(new BigDecimal("1200.0"));

            harness.processElement(flashCrash, 1_735_100_420_000L);

            List<MlAnomalyScoreEvent> scores = harness.extractOutputValues();
            assertThat(scores).hasSize(1);
            MlAnomalyScoreEvent scoreEvent = scores.get(0);
            assertThat(scoreEvent.isAnomaly()).isTrue();
            assertThat(scoreEvent.getSeverity()).isIn("WARN", "CRITICAL");
            assertThat(scoreEvent.getInferenceLatencyUs()).isGreaterThan(0L);

            var alerts = harness.getSideOutput(OnnxAnomalyScoringFunction.ML_ALERT_TAG);
            assertThat(alerts).hasSize(1);
            ThresholdAlert alert = alerts.poll().getValue();
            assertThat(alert.getRuleName()).isEqualTo(RuleDefinition.ML_ISOLATION_FOREST);
            assertThat(alert.getRuleVersion()).isEqualTo(1);
            assertThat(alert.getSymbol()).isEqualTo("BTCUSDT");

            var enrichedQueue = harness.getSideOutput(OnnxAnomalyScoringFunction.ENRICHED_SNAPSHOT_TAG);
            assertThat(enrichedQueue).hasSize(2);
            enrichedQueue.poll(); // discard warmup
            SymbolFeatureSnapshot enriched = enrichedQueue.poll().getValue();
            assertThat(enriched.getMlAnomalyScore()).isEqualByComparingTo(scoreEvent.getAnomalyScore());
            assertThat(enriched.getMlModelVersion()).isEqualTo("v1");
        }

        // Kill-switch (--onnx-enabled=false): passes snapshots through cleanly with zero ML scores
        OnnxAnomalyScoringFunction disabledFn = new OnnxAnomalyScoringFunction(
                false, "", null, null, 60_000L);
        try (KeyedOneInputStreamOperatorTestHarness<String, SymbolFeatureSnapshot, MlAnomalyScoreEvent> harness =
                     ProcessFunctionTestHarnesses.forKeyedProcessFunction(
                             disabledFn, SymbolFeatureSnapshot::getSymbol, Types.STRING)) {
            harness.open();
            SymbolFeatureSnapshot snap = new SymbolFeatureSnapshot(
                    "ETHUSDT", 1_735_100_420_000L,
                    new BigDecimal("3200.00"), new BigDecimal("-0.0480"),
                    new BigDecimal("-0.0620"), new BigDecimal("-0.0750"),
                    new BigDecimal("3000.0"), new BigDecimal("200.0"),
                    new BigDecimal("3280.00"), 10000L);
            snap.setWindowStart(1_735_100_360_000L);
            snap.setHighLowSpread(new BigDecimal("0.0580"));
            snap.setTradeCountBaselineMean(new BigDecimal("900.0"));

            harness.processElement(snap, 1_735_100_420_000L);
            assertThat(harness.extractOutputValues()).isEmpty();
            assertThat(harness.getSideOutput(OnnxAnomalyScoringFunction.ML_ALERT_TAG)).isNullOrEmpty();
            assertThat(harness.getSideOutput(OnnxAnomalyScoringFunction.ENRICHED_SNAPSHOT_TAG)).hasSize(1);
        }
    }

    @Test
    void influxLineEncoderFormatsMlAnomalyScores() {
        MlAnomalyScoreEvent event = new MlAnomalyScoreEvent(
                "BTCUSDT",
                1_735_100_420_000L,
                1_735_100_360_000L,
                1_735_100_420_000L,
                "market-anomaly-iforest",
                "v1",
                new BigDecimal("0.142500"),
                new BigDecimal("-0.142500"),
                true,
                "CRITICAL",
                180L,
                new BigDecimal("-0.04800000"),
                new BigDecimal("0.05800000"),
                new BigDecimal("15.0000"),
                new BigDecimal("10.8333"));

        String line = InfluxLineProtocolEncoder.encodeMlAnomalyScore(event);
        assertThat(line).startsWith("ml_anomaly_scores,symbol=BTCUSDT,model_version=v1,severity=CRITICAL ");
        assertThat(line).contains("anomaly_score=0.142500");
        assertThat(line).contains("raw_score=-0.142500");
        assertThat(line).contains("is_anomaly=true");
        assertThat(line).contains("inference_latency_us=180i");
        assertThat(line).endsWith(" 1735100420000");
    }

    @Test
    void miniClusterEndToEndEmitsMlScoresAndCooldownSuppressedAlerts() throws Exception {
        List<AggTradeEvent> trades = buildWarmupAndCrashTrades();
        String runId = UUID.randomUUID().toString();
        COLLECTED.put(runId + ":scores", new CopyOnWriteArrayList<>());
        COLLECTED.put(runId + ":snapshots", new CopyOnWriteArrayList<>());
        COLLECTED.put(runId + ":alerts", new CopyOnWriteArrayList<>());

        try {
            Configuration config = new Configuration();
            config.set(PipelineOptions.GENERIC_TYPES, false);

            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(config);
            env.setParallelism(1);

            DataStream<AggTradeEvent> tradeStream = env
                    .fromData(trades)
                    .assignTimestampsAndWatermarks(staticWatermarkStrategy());

            Map<String, RuleDefinition> staticRules = StaticRuleSnapshotLoader.defaultAllRules(
                    new BigDecimal("0.015"),
                    new BigDecimal("3.0"),
                    new BigDecimal("3.0"),
                    new BigDecimal("0.010"),
                    60_000L);

            PipelineOutputs outputs = CryptoAnomalyPipeline.build(
                    tradeStream,
                    CryptoAnomalyPipeline.emptyRuleStream(tradeStream),
                    Duration.ofSeconds(2),
                    Duration.ofSeconds(60),
                    5,
                    60,
                    new StaticRuleSnapshotLoader(staticRules),
                    1,
                    true,
                    "",
                    null,
                    null);

            outputs.mlAnomalyScores().sinkTo(new CollectingSink<>(runId + ":scores"));
            outputs.featureSnapshots().sinkTo(new CollectingSink<>(runId + ":snapshots"));
            outputs.alerts().sinkTo(new CollectingSink<>(runId + ":alerts"));

            env.execute("stage7-onnx-e2e-test");

            @SuppressWarnings("unchecked")
            List<MlAnomalyScoreEvent> mlScores = (List<MlAnomalyScoreEvent>) (List<?>) COLLECTED.get(runId + ":scores");
            @SuppressWarnings("unchecked")
            List<SymbolFeatureSnapshot> snapshots =
                    (List<SymbolFeatureSnapshot>) (List<?>) COLLECTED.get(runId + ":snapshots");
            @SuppressWarnings("unchecked")
            List<ThresholdAlert> alerts = (List<ThresholdAlert>) (List<?>) COLLECTED.get(runId + ":alerts");

            assertThat(mlScores).isNotEmpty();
            assertThat(snapshots).anyMatch(s -> s.getMlAnomalyScore() != null && "v1".equals(s.getMlModelVersion()));

            List<ThresholdAlert> mlAlerts = alerts.stream()
                    .filter(a -> RuleDefinition.ML_ISOLATION_FOREST.equals(a.getRuleName()))
                    .toList();
            assertThat(mlAlerts).isNotEmpty();
            assertThat(mlAlerts.stream().filter(ThresholdAlert::isShouldNotify).count())
                    .as("60s cooldown suppresses duplicate ML alerts in rapid crash burst")
                    .isEqualTo(1L);
        } finally {
            COLLECTED.remove(runId + ":scores");
            COLLECTED.remove(runId + ":snapshots");
            COLLECTED.remove(runId + ":alerts");
        }
    }

    private static WatermarkStrategy<AggTradeEvent> staticWatermarkStrategy() {
        return WatermarkStrategy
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
    }

    private static List<AggTradeEvent> buildWarmupAndCrashTrades() {
        List<AggTradeEvent> trades = new ArrayList<>();
        long base = 1_735_100_040_000L; // Exact minute boundary
        long tradeId = 1L;

        // 7 calm minutes for baseline warmup (each minute has stable price, small qty, 4 trades)
        for (int minute = 0; minute < 7; minute++) {
            long minStart = base + minute * 60_000L;
            BigDecimal price = new BigDecimal("50000.00").add(BigDecimal.valueOf(minute));
            for (int t = 0; t < 4; t++) {
                trades.add(new AggTradeEvent(
                        "BTCUSDT",
                        tradeId++,
                        price,
                        new BigDecimal("0.10"),
                        minStart + 10_000L + t * 12_000L,
                        t % 2 == 0,
                        false,
                        minStart + 10_000L + t * 12_000L));
            }
        }

        // Massive multivariate anomaly at minute 7 (flash crash -6% + 20x volume + high trade intensity)
        long anomalyMinuteStart = base + 7 * 60_000L;
        trades.add(new AggTradeEvent(
                "BTCUSDT",
                tradeId++,
                new BigDecimal("50000.00"),
                new BigDecimal("0.10"),
                anomalyMinuteStart + 5_000L,
                true,
                false,
                anomalyMinuteStart + 5_000L));
        for (int i = 0; i < 12; i++) {
            trades.add(new AggTradeEvent(
                    "BTCUSDT",
                    tradeId++,
                    new BigDecimal("47000.00"),
                    new BigDecimal("1.50"),
                    anomalyMinuteStart + 15_000L + i * 2_000L,
                    false,
                    false,
                    anomalyMinuteStart + 15_000L + i * 2_000L));
        }

        // Advance watermark past the anomaly slides cleanly
        trades.add(new AggTradeEvent(
                "BTCUSDT",
                tradeId,
                new BigDecimal("47000.00"),
                new BigDecimal("0.05"),
                anomalyMinuteStart + 120_000L,
                true,
                false,
                anomalyMinuteStart + 120_000L));

        return trades;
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
                    List<Object> target = COLLECTED.get(key);
                    if (target != null) {
                        target.add(element);
                    }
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
