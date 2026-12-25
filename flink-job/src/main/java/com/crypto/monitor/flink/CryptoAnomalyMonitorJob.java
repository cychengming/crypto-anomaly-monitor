package com.crypto.monitor.flink;

import com.crypto.monitor.common.model.AggTradeEvent;
import com.crypto.monitor.common.model.PipelineHealthEvent;
import com.crypto.monitor.common.model.ThresholdAlert;
import com.crypto.monitor.common.model.WindowMetric;
import com.crypto.monitor.flink.alert.AlertLoggingSink;
import com.crypto.monitor.flink.alert.AlertSuppressionState;
import com.crypto.monitor.flink.config.JobConfig;
import com.crypto.monitor.flink.pipeline.CryptoAnomalyPipeline;
import com.crypto.monitor.flink.pipeline.CryptoAnomalyPipeline.PipelineOutputs;
import com.crypto.monitor.flink.serialization.AggTradeDeserializationSchema;
import com.crypto.monitor.flink.sink.InfluxDbPipelineHealthSink;
import com.crypto.monitor.flink.sink.InfluxDbWindowMetricSink;
import com.crypto.monitor.flink.sink.MySqlAlertSink;
import com.crypto.monitor.flink.sink.RedisLatestStateSink;
import java.time.Duration;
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
 * Stage 3 Flink stream-processing job:
 * Kafka {@code agg-trades} -> 1m/10s sliding windows -> InfluxDB 2.x, Redis latest snapshots,
 * event-time alert suppression, and MySQL idempotent alert upserts.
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
        verifyPojoType(ThresholdAlert.class);
        verifyPojoType(PipelineHealthEvent.class);
        verifyPojoType(AlertSuppressionState.class);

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

        LOG.info(
                "Starting CryptoAnomalyMonitorJob (bootstrap={}, topic={}, groupId={}, startingOffsets={}, "
                        + "parallelism={}, outOfOrderness={}s, allowedLateness={}s, idleness={}s, "
                        + "checkpointIntervalMs={}, priceThreshold={}, alertCooldownMs={}, "
                        + "mysqlEnabled={}, redisEnabled={}, influx={}/{}/{},{})",
                jobConfig.kafkaBootstrap(),
                jobConfig.kafkaTopic(),
                jobConfig.kafkaGroupId(),
                jobConfig.startingOffsets(),
                jobConfig.parallelism(),
                jobConfig.outOfOrdernessSeconds(),
                jobConfig.allowedLatenessSeconds(),
                jobConfig.idlenessSeconds(),
                jobConfig.checkpointIntervalMs(),
                jobConfig.priceChangeThreshold().toPlainString(),
                jobConfig.alertCooldownMs(),
                jobConfig.mysqlEnabled(),
                jobConfig.redisEnabled(),
                jobConfig.influxUrl(),
                jobConfig.influxOrg(),
                jobConfig.influxBucket(),
                jobConfig.influxHealthBucket());

        DataStream<AggTradeEvent> trades = env.fromSource(kafkaSource, watermarkStrategy, "kafka-agg-trades");

        PipelineOutputs outputs = CryptoAnomalyPipeline.build(
                trades,
                Duration.ofSeconds(jobConfig.allowedLatenessSeconds()),
                jobConfig.priceChangeThreshold(),
                Duration.ofMillis(jobConfig.alertCooldownMs()));

        outputs.windowMetrics()
                .sinkTo(new InfluxDbWindowMetricSink(
                        jobConfig.influxUrl(),
                        jobConfig.influxOrg(),
                        jobConfig.influxBucket(),
                        jobConfig.influxToken(),
                        jobConfig.influxBatchSize(),
                        jobConfig.influxFlushMs()))
                .name("influxdb-window-metrics-sink");

        if (jobConfig.redisEnabled()) {
            outputs.windowMetrics()
                    .sinkTo(new RedisLatestStateSink(
                            jobConfig.redisHost(),
                            jobConfig.redisPort(),
                            jobConfig.redisTtlSeconds()))
                    .name("redis-latest-state-sink");
        }

        outputs.lateHealthEvents()
                .sinkTo(new InfluxDbPipelineHealthSink(
                        jobConfig.influxUrl(),
                        jobConfig.influxOrg(),
                        jobConfig.influxHealthBucket(),
                        jobConfig.influxToken(),
                        1,
                        jobConfig.influxFlushMs()))
                .name("influxdb-pipeline-health-sink");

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
