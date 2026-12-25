package com.crypto.monitor.flink;

import com.crypto.monitor.common.model.AggTradeEvent;
import com.crypto.monitor.common.model.WindowMetric;
import com.crypto.monitor.flink.alert.AlertLoggingSink;
import com.crypto.monitor.flink.alert.FixedPriceMoveAlertFunction;
import com.crypto.monitor.flink.config.JobConfig;
import com.crypto.monitor.flink.serialization.AggTradeDeserializationSchema;
import com.crypto.monitor.flink.sink.InfluxDbWindowMetricSink;
import com.crypto.monitor.flink.window.TradeWindowAggregateFunction;
import com.crypto.monitor.flink.window.WindowMetricProcessFunction;
import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.PojoTypeInfo;
import org.apache.flink.api.java.typeutils.TypeExtractor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stage 1 Flink stream-processing job:
 * Kafka {@code agg-trades} -> 1-minute sliding windows (10-second slide) -> InfluxDB 2.x + threshold alert logging.
 */
public final class CryptoAnomalyMonitorJob {

    private static final Logger LOG = LoggerFactory.getLogger(CryptoAnomalyMonitorJob.class);

    private CryptoAnomalyMonitorJob() {
    }

    public static void main(String[] args) throws Exception {
        JobConfig jobConfig = JobConfig.fromArgsAndEnv(args);

        Configuration flinkConfig = new Configuration();
        flinkConfig.set(PipelineOptions.GENERIC_TYPES, false);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(flinkConfig);
        env.setParallelism(jobConfig.parallelism());

        verifyPojoType(AggTradeEvent.class);
        verifyPojoType(WindowMetric.class);

        OffsetsInitializer offsetsInitializer = "earliest".equals(jobConfig.startingOffsets())
                ? OffsetsInitializer.earliest()
                : OffsetsInitializer.latest();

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
                        + "parallelism={}, outOfOrderness={}s, idleness={}s, priceThreshold={}, influx={}/{}/{})",
                jobConfig.kafkaBootstrap(),
                jobConfig.kafkaTopic(),
                jobConfig.kafkaGroupId(),
                jobConfig.startingOffsets(),
                jobConfig.parallelism(),
                jobConfig.outOfOrdernessSeconds(),
                jobConfig.idlenessSeconds(),
                jobConfig.priceChangeThreshold().toPlainString(),
                jobConfig.influxUrl(),
                jobConfig.influxOrg(),
                jobConfig.influxBucket());

        DataStream<WindowMetric> windowMetrics = env
                .fromSource(kafkaSource, watermarkStrategy, "kafka-agg-trades")
                .filter(event -> event != null && event.getSymbol() != null)
                .name("filter-valid-trades")
                .keyBy(AggTradeEvent::getSymbol)
                .window(SlidingEventTimeWindows.of(Duration.ofMinutes(1), Duration.ofSeconds(10)))
                .aggregate(new TradeWindowAggregateFunction(), new WindowMetricProcessFunction())
                .name("sliding-1m-10s-window");

        windowMetrics
                .sinkTo(new InfluxDbWindowMetricSink(
                        jobConfig.influxUrl(),
                        jobConfig.influxOrg(),
                        jobConfig.influxBucket(),
                        jobConfig.influxToken(),
                        jobConfig.influxBatchSize(),
                        jobConfig.influxFlushMs()))
                .name("influxdb-window-metrics-sink");

        windowMetrics
                .flatMap(new FixedPriceMoveAlertFunction(jobConfig.priceChangeThreshold()))
                .name("fixed-price-move-rule")
                .sinkTo(new AlertLoggingSink())
                .name("alert-logging-sink");

        env.execute("crypto-anomaly-monitor");
    }

    private static <T> void verifyPojoType(Class<T> clazz) {
        TypeInformation<T> typeInfo = TypeExtractor.getForClass(clazz);
        if (!(typeInfo instanceof PojoTypeInfo)) {
            throw new IllegalStateException(clazz.getSimpleName() + " must resolve to PojoTypeInfo, got: " + typeInfo);
        }
    }
}
