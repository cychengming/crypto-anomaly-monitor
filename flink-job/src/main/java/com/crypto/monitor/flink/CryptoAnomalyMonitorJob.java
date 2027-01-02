package com.crypto.monitor.flink;

import com.crypto.monitor.common.model.AggTradeEvent;
import com.crypto.monitor.common.model.MlAnomalyScoreEvent;
import com.crypto.monitor.common.model.PipelineHealthEvent;
import com.crypto.monitor.common.model.RuleDefinition;
import com.crypto.monitor.common.model.SymbolFeatureSnapshot;
import com.crypto.monitor.common.model.SymbolRegimeState;
import com.crypto.monitor.common.model.SymbolRegimeTransitionEvent;
import com.crypto.monitor.common.model.ThresholdAlert;
import com.crypto.monitor.common.model.WindowMetric;
import com.crypto.monitor.flink.alert.AlertLoggingSink;
import com.crypto.monitor.flink.alert.AlertSuppressionState;
import com.crypto.monitor.flink.config.JobConfig;
import com.crypto.monitor.flink.pipeline.CryptoAnomalyPipeline;
import com.crypto.monitor.flink.pipeline.CryptoAnomalyPipeline.PipelineOutputs;
import com.crypto.monitor.flink.rules.MinuteSummary;
import com.crypto.monitor.flink.rules.MySqlRuleSnapshotLoader;
import com.crypto.monitor.flink.rules.StaticRuleSnapshotLoader;
import com.crypto.monitor.flink.serialization.AggTradeDeserializationSchema;
import com.crypto.monitor.flink.serialization.RuleDefinitionDeserializationSchema;
import com.crypto.monitor.flink.sink.InfluxDbMlAnomalySink;
import com.crypto.monitor.flink.sink.InfluxDbMlRegimeSink;
import com.crypto.monitor.flink.sink.InfluxDbPipelineHealthSink;
import com.crypto.monitor.flink.sink.InfluxDbWindowMetricSink;
import com.crypto.monitor.flink.sink.MySqlAlertSink;
import com.crypto.monitor.flink.sink.RedisLatestStateSink;
import com.crypto.monitor.flink.sink.WebhookNotificationSink;
import java.time.Duration;
import java.util.Map;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.PojoTypeInfo;
import org.apache.flink.api.java.typeutils.TypeExtractor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stage 4 Flink stream-processing job:
 * Kafka {@code agg-trades} + {@code rule-changes} -> 1m/10s sliding windows -> minute-boundary baselines,
 * adaptive rules, InfluxDB 2.x, Redis 5m/15m Lua snapshots, event-time suppression, and MySQL upserts.
 */
public final class CryptoAnomalyMonitorJob {

    private static final Logger LOG = LoggerFactory.getLogger(CryptoAnomalyMonitorJob.class);

    private CryptoAnomalyMonitorJob() {
    }

    public static void main(String[] args) throws Exception {
        JobConfig jobConfig = JobConfig.fromArgsAndEnv(args);

        Configuration flinkConfig = new Configuration();
        CryptoAnomalyPipeline.configureCheckpointing(flinkConfig, jobConfig);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(flinkConfig);
        env.setParallelism(jobConfig.parallelism());

        verifyPojoType(AggTradeEvent.class);
        verifyPojoType(WindowMetric.class);
        verifyPojoType(SymbolFeatureSnapshot.class);
        verifyPojoType(RuleDefinition.class);
        verifyPojoType(MinuteSummary.class);
        verifyPojoType(ThresholdAlert.class);
        verifyPojoType(PipelineHealthEvent.class);
        verifyPojoType(AlertSuppressionState.class);
        verifyPojoType(MlAnomalyScoreEvent.class);
        verifyPojoType(SymbolRegimeState.class);
        verifyPojoType(SymbolRegimeTransitionEvent.class);

        OffsetsInitializer offsetsInitializer = resolveOffsetsInitializer(jobConfig.startingOffsets());

        KafkaSource<AggTradeEvent> kafkaSource = KafkaSource.<AggTradeEvent>builder()
                .setBootstrapServers(jobConfig.kafkaBootstrap())
                .setTopics(jobConfig.kafkaTopic())
                .setGroupId(jobConfig.kafkaGroupId())
                .setStartingOffsets(offsetsInitializer)
                .setProperty("enable.auto.commit", "false")
                .setValueOnlyDeserializer(new AggTradeDeserializationSchema())
                .build();

        WatermarkStrategy<AggTradeEvent> watermarkStrategy = WatermarkStrategy
                .<AggTradeEvent>forBoundedOutOfOrderness(Duration.ofSeconds(jobConfig.outOfOrdernessSeconds()))
                .withTimestampAssigner((event, recordTimestamp) -> event.getTradeTime())
                .withIdleness(Duration.ofSeconds(jobConfig.idlenessSeconds()));

        boolean subscribeRulesFromKafka =
                jobConfig.dynamicRulesEnabled() && jobConfig.pinnedRuleVersion() == null;

        LOG.info(
                "Starting CryptoAnomalyMonitorJob (bootstrap={}, topic={}, rulesTopic={}, groupId={}, "
                        + "startingOffsets={}, dynamicRules={}, pinnedRuleVersion={}, parallelism={}, "
                        + "outOfOrderness={}s, allowedLateness={}s, idleness={}s, checkpointIntervalMs={}, "
                        + "priceThreshold={}, volumeSurgeMultiplier={}, zScoreThreshold={}, vwapThreshold={}, "
                        + "warmupMin={}, historyMin={}, alertCooldownMs={}, influxEnabled={}, "
                        + "mysqlEnabled={}, redisEnabled={} (batch={},flushMs={}), webhookEnabled={}, "
                        + "onnxEnabled={} (modelPath={}), influx={}/{}/{},{})",
                jobConfig.kafkaBootstrap(),
                jobConfig.kafkaTopic(),
                jobConfig.rulesTopic(),
                jobConfig.kafkaGroupId(),
                jobConfig.startingOffsets(),
                subscribeRulesFromKafka,
                jobConfig.pinnedRuleVersion(),
                jobConfig.parallelism(),
                jobConfig.outOfOrdernessSeconds(),
                jobConfig.allowedLatenessSeconds(),
                jobConfig.idlenessSeconds(),
                jobConfig.checkpointIntervalMs(),
                jobConfig.priceChangeThreshold().toPlainString(),
                jobConfig.volumeSurgeMultiplier().toPlainString(),
                jobConfig.returnZScoreThreshold().toPlainString(),
                jobConfig.vwapDeviationThreshold().toPlainString(),
                jobConfig.baselineWarmupMinutes(),
                jobConfig.baselineHistoryMinutes(),
                jobConfig.alertCooldownMs(),
                jobConfig.influxEnabled(),
                jobConfig.mysqlEnabled(),
                jobConfig.redisEnabled(),
                jobConfig.redisBatchSize(),
                jobConfig.redisFlushMs(),
                jobConfig.webhookUrl() != null && !jobConfig.webhookUrl().isBlank(),
                jobConfig.onnxEnabled(),
                (jobConfig.onnxModelPath() == null || jobConfig.onnxModelPath().isBlank())
                        ? "classpath"
                        : jobConfig.onnxModelPath(),
                jobConfig.influxUrl(),
                jobConfig.influxOrg(),
                jobConfig.influxBucket(),
                jobConfig.influxHealthBucket());

        DataStream<AggTradeEvent> trades = env.fromSource(kafkaSource, watermarkStrategy, "kafka-agg-trades");

        DataStream<RuleDefinition> ruleChanges;
        if (subscribeRulesFromKafka) {
            KafkaSource<RuleDefinition> rulesSource = KafkaSource.<RuleDefinition>builder()
                    .setBootstrapServers(jobConfig.kafkaBootstrap())
                    .setTopics(jobConfig.rulesTopic())
                    .setGroupId(jobConfig.rulesGroupId())
                    .setStartingOffsets(OffsetsInitializer.earliest())
                    .setProperty("enable.auto.commit", "false")
                    .setValueOnlyDeserializer(new RuleDefinitionDeserializationSchema())
                    .build();
            ruleChanges = env.fromSource(
                    rulesSource,
                    WatermarkStrategy.noWatermarks(),
                    "kafka-rule-changes")
                    .setParallelism(1);
        } else {
            ruleChanges = CryptoAnomalyPipeline.emptyRuleStream(trades);
        }

        Map<String, RuleDefinition> defaultRules = StaticRuleSnapshotLoader.defaultAllRules(
                jobConfig.priceChangeThreshold(),
                jobConfig.volumeSurgeMultiplier(),
                jobConfig.returnZScoreThreshold(),
                jobConfig.vwapDeviationThreshold(),
                jobConfig.alertCooldownMs());

        MySqlRuleSnapshotLoader fallbackLoader = new MySqlRuleSnapshotLoader(
                jobConfig.mysqlEnabled(),
                jobConfig.mysqlUrl(),
                jobConfig.mysqlUser(),
                jobConfig.mysqlPassword(),
                defaultRules);

        PipelineOutputs outputs = CryptoAnomalyPipeline.build(
                trades,
                ruleChanges,
                Duration.ofSeconds(jobConfig.allowedLatenessSeconds()),
                Duration.ofMillis(jobConfig.alertCooldownMs()),
                jobConfig.baselineWarmupMinutes(),
                jobConfig.baselineHistoryMinutes(),
                fallbackLoader,
                jobConfig.pinnedRuleVersion(),
                jobConfig.onnxEnabled(),
                jobConfig.onnxModelPath(),
                jobConfig.onnxWarnThreshold(),
                jobConfig.onnxCriticalThreshold(),
                jobConfig.mlRegimeCooldownMs());

        if (jobConfig.influxEnabled()) {
            outputs.windowMetrics()
                    .sinkTo(new InfluxDbWindowMetricSink(
                            jobConfig.influxUrl(),
                            jobConfig.influxOrg(),
                            jobConfig.influxBucket(),
                            jobConfig.influxToken(),
                            jobConfig.influxBatchSize(),
                            jobConfig.influxFlushMs()))
                    .name("influxdb-window-metrics-sink");

            if (jobConfig.onnxEnabled()) {
                outputs.mlAnomalyScores()
                        .sinkTo(new InfluxDbMlAnomalySink(
                                jobConfig.influxUrl(),
                                jobConfig.influxOrg(),
                                jobConfig.influxBucket(),
                                jobConfig.influxToken(),
                                jobConfig.influxBatchSize(),
                                jobConfig.influxFlushMs()))
                        .name("influxdb-ml-anomaly-scores-sink");

                outputs.mlRegimeTransitions()
                        .sinkTo(new InfluxDbMlRegimeSink(
                                jobConfig.influxUrl(),
                                jobConfig.influxOrg(),
                                jobConfig.influxBucket(),
                                jobConfig.influxToken(),
                                1,
                                jobConfig.influxFlushMs()))
                        .name("influxdb-ml-regime-transitions-sink");
            }
        }

        if (jobConfig.redisEnabled()) {
            outputs.featureSnapshots()
                    .sinkTo(new RedisLatestStateSink(
                            jobConfig.redisHost(),
                            jobConfig.redisPort(),
                            jobConfig.redisTtlSeconds(),
                            jobConfig.redisBatchSize(),
                            jobConfig.redisFlushMs()))
                    .name("redis-latest-state-sink");
        }

        if (jobConfig.influxEnabled()) {
            outputs.lateHealthEvents()
                    .sinkTo(new InfluxDbPipelineHealthSink(
                            jobConfig.influxUrl(),
                            jobConfig.influxOrg(),
                            jobConfig.influxHealthBucket(),
                            jobConfig.influxToken(),
                            1,
                            jobConfig.influxFlushMs()))
                    .name("influxdb-pipeline-health-sink");
        }

        outputs.alerts()
                .sinkTo(new AlertLoggingSink())
                .name("alert-logging-sink");

        if (jobConfig.mysqlEnabled()) {
            outputs.alerts()
                    .sinkTo(new MySqlAlertSink(
                            jobConfig.mysqlUrl(),
                            jobConfig.mysqlUser(),
                            jobConfig.mysqlPassword(),
                            jobConfig.mysqlBatchSize(),
                            jobConfig.mysqlFlushMs()))
                    .name("mysql-alert-sink");
        }

        if (jobConfig.webhookUrl() != null && !jobConfig.webhookUrl().isBlank()) {
            outputs.alerts()
                    .sinkTo(new WebhookNotificationSink(
                            jobConfig.webhookUrl(),
                            jobConfig.webhookRateLimitPerMinute(),
                            jobConfig.webhookTimeoutMs()))
                    .name("webhook-notification-sink");
        }

        env.execute("crypto-anomaly-monitor");
    }

    static OffsetsInitializer resolveOffsetsInitializer(String startingOffsets) {
        return switch (startingOffsets) {
            case "earliest" -> OffsetsInitializer.earliest();
            case "latest" -> OffsetsInitializer.latest();
            case "committed-earliest" -> OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST);
            case "committed-latest" -> OffsetsInitializer.committedOffsets(OffsetResetStrategy.LATEST);
            default -> throw new IllegalArgumentException("Unsupported startingOffsets: " + startingOffsets);
        };
    }

    private static <T> void verifyPojoType(Class<T> clazz) {
        TypeInformation<T> typeInfo = TypeExtractor.getForClass(clazz);
        if (!(typeInfo instanceof PojoTypeInfo)) {
            throw new IllegalStateException(clazz.getSimpleName() + " must resolve to PojoTypeInfo, got: " + typeInfo);
        }
    }
}
