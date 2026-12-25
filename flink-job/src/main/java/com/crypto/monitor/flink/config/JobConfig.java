package com.crypto.monitor.flink.config;

import com.crypto.monitor.common.config.KafkaTopics;
import java.io.File;
import java.io.Serializable;
import java.math.BigDecimal;
import java.util.Locale;

/**
 * Runtime configuration for the Flink anomaly monitoring job.
 */
public record JobConfig(
        String kafkaBootstrap,
        String kafkaTopic,
        String kafkaGroupId,
        String startingOffsets,
        int parallelism,
        long outOfOrdernessSeconds,
        long allowedLatenessSeconds,
        long idlenessSeconds,
        long checkpointIntervalMs,
        long checkpointTimeoutMs,
        long checkpointMinPauseMs,
        String checkpointDir,
        BigDecimal priceChangeThreshold,
        String influxUrl,
        String influxOrg,
        String influxBucket,
        String influxHealthBucket,
        String influxToken,
        int influxBatchSize,
        long influxFlushMs) implements Serializable {

    public static JobConfig fromArgsAndEnv(String[] args) {
        String kafkaBootstrap = envOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String kafkaTopic = envOrDefault("KAFKA_TRADES_TOPIC", KafkaTopics.AGG_TRADES);
        String kafkaGroupId = envOrDefault("KAFKA_GROUP_ID", "crypto-anomaly-monitor");
        String startingOffsets = envOrDefault("KAFKA_STARTING_OFFSETS", "committed-latest");
        int parallelism = Integer.parseInt(envOrDefault("FLINK_PARALLELISM", "2"));
        long outOfOrdernessSeconds = Long.parseLong(envOrDefault("WATERMARK_OUT_OF_ORDERNESS_SECONDS", "5"));
        long allowedLatenessSeconds = Long.parseLong(envOrDefault("WATERMARK_ALLOWED_LATENESS_SECONDS", "5"));
        long idlenessSeconds = Long.parseLong(envOrDefault("WATERMARK_IDLENESS_SECONDS", "15"));
        long checkpointIntervalMs = Long.parseLong(envOrDefault("FLINK_CHECKPOINT_INTERVAL_MS", "10000"));
        long checkpointTimeoutMs = Long.parseLong(envOrDefault("FLINK_CHECKPOINT_TIMEOUT_MS", "60000"));
        long checkpointMinPauseMs = Long.parseLong(envOrDefault("FLINK_CHECKPOINT_MIN_PAUSE_MS", "5000"));
        String checkpointDir = envOrDefault(
                "FLINK_CHECKPOINT_DIR",
                new File("checkpoints").getAbsoluteFile().toURI().toString());
        BigDecimal priceChangeThreshold = new BigDecimal(envOrDefault("ALERT_PRICE_CHANGE_THRESHOLD", "0.005"));
        String influxUrl = envOrDefault("INFLUXDB_URL", "http://localhost:8086");
        String influxOrg = envOrDefault("INFLUXDB_ORG", "crypto-monitor");
        String influxBucket = envOrDefault("INFLUXDB_METRICS_BUCKET", "window_metrics");
        String influxHealthBucket = envOrDefault("INFLUXDB_HEALTH_BUCKET", "pipeline_health");
        String influxToken = envOrDefault("INFLUXDB_TOKEN", "crypto-monitor-dev-token");
        int influxBatchSize = Integer.parseInt(envOrDefault("INFLUXDB_BATCH_SIZE", "50"));
        long influxFlushMs = Long.parseLong(envOrDefault("INFLUXDB_FLUSH_MS", "2000"));

        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if (arg.startsWith("--kafka-bootstrap=")) {
                kafkaBootstrap = arg.substring("--kafka-bootstrap=".length());
            } else if ("--kafka-bootstrap".equals(arg) && i + 1 < args.length) {
                kafkaBootstrap = args[++i];
            } else if (arg.startsWith("--kafka-topic=")) {
                kafkaTopic = arg.substring("--kafka-topic=".length());
            } else if ("--kafka-topic".equals(arg) && i + 1 < args.length) {
                kafkaTopic = args[++i];
            } else if (arg.startsWith("--kafka-group-id=")) {
                kafkaGroupId = arg.substring("--kafka-group-id=".length());
            } else if ("--kafka-group-id".equals(arg) && i + 1 < args.length) {
                kafkaGroupId = args[++i];
            } else if (arg.startsWith("--starting-offsets=")) {
                startingOffsets = arg.substring("--starting-offsets=".length());
            } else if ("--starting-offsets".equals(arg) && i + 1 < args.length) {
                startingOffsets = args[++i];
            } else if (arg.startsWith("--parallelism=")) {
                parallelism = Integer.parseInt(arg.substring("--parallelism=".length()));
            } else if ("--parallelism".equals(arg) && i + 1 < args.length) {
                parallelism = Integer.parseInt(args[++i]);
            } else if (arg.startsWith("--out-of-orderness-seconds=")) {
                outOfOrdernessSeconds = Long.parseLong(arg.substring("--out-of-orderness-seconds=".length()));
            } else if ("--out-of-orderness-seconds".equals(arg) && i + 1 < args.length) {
                outOfOrdernessSeconds = Long.parseLong(args[++i]);
            } else if (arg.startsWith("--allowed-lateness-seconds=")) {
                allowedLatenessSeconds = Long.parseLong(arg.substring("--allowed-lateness-seconds=".length()));
            } else if ("--allowed-lateness-seconds".equals(arg) && i + 1 < args.length) {
                allowedLatenessSeconds = Long.parseLong(args[++i]);
            } else if (arg.startsWith("--idleness-seconds=")) {
                idlenessSeconds = Long.parseLong(arg.substring("--idleness-seconds=".length()));
            } else if ("--idleness-seconds".equals(arg) && i + 1 < args.length) {
                idlenessSeconds = Long.parseLong(args[++i]);
            } else if (arg.startsWith("--checkpoint-interval-ms=")) {
                checkpointIntervalMs = Long.parseLong(arg.substring("--checkpoint-interval-ms=".length()));
            } else if ("--checkpoint-interval-ms".equals(arg) && i + 1 < args.length) {
                checkpointIntervalMs = Long.parseLong(args[++i]);
            } else if (arg.startsWith("--checkpoint-timeout-ms=")) {
                checkpointTimeoutMs = Long.parseLong(arg.substring("--checkpoint-timeout-ms=".length()));
            } else if ("--checkpoint-timeout-ms".equals(arg) && i + 1 < args.length) {
                checkpointTimeoutMs = Long.parseLong(args[++i]);
            } else if (arg.startsWith("--checkpoint-min-pause-ms=")) {
                checkpointMinPauseMs = Long.parseLong(arg.substring("--checkpoint-min-pause-ms=".length()));
            } else if ("--checkpoint-min-pause-ms".equals(arg) && i + 1 < args.length) {
                checkpointMinPauseMs = Long.parseLong(args[++i]);
            } else if (arg.startsWith("--checkpoint-dir=")) {
                checkpointDir = arg.substring("--checkpoint-dir=".length());
            } else if ("--checkpoint-dir".equals(arg) && i + 1 < args.length) {
                checkpointDir = args[++i];
            } else if (arg.startsWith("--price-change-threshold=")) {
                priceChangeThreshold = new BigDecimal(arg.substring("--price-change-threshold=".length()));
            } else if ("--price-change-threshold".equals(arg) && i + 1 < args.length) {
                priceChangeThreshold = new BigDecimal(args[++i]);
            } else if (arg.startsWith("--influx-url=")) {
                influxUrl = arg.substring("--influx-url=".length());
            } else if ("--influx-url".equals(arg) && i + 1 < args.length) {
                influxUrl = args[++i];
            } else if (arg.startsWith("--influx-org=")) {
                influxOrg = arg.substring("--influx-org=".length());
            } else if ("--influx-org".equals(arg) && i + 1 < args.length) {
                influxOrg = args[++i];
            } else if (arg.startsWith("--influx-bucket=")) {
                influxBucket = arg.substring("--influx-bucket=".length());
            } else if ("--influx-bucket".equals(arg) && i + 1 < args.length) {
                influxBucket = args[++i];
            } else if (arg.startsWith("--influx-health-bucket=")) {
                influxHealthBucket = arg.substring("--influx-health-bucket=".length());
            } else if ("--influx-health-bucket".equals(arg) && i + 1 < args.length) {
                influxHealthBucket = args[++i];
            } else if (arg.startsWith("--influx-token=")) {
                influxToken = arg.substring("--influx-token=".length());
            } else if ("--influx-token".equals(arg) && i + 1 < args.length) {
                influxToken = args[++i];
            } else if (arg.startsWith("--influx-batch-size=")) {
                influxBatchSize = Integer.parseInt(arg.substring("--influx-batch-size=".length()));
            } else if ("--influx-batch-size".equals(arg) && i + 1 < args.length) {
                influxBatchSize = Integer.parseInt(args[++i]);
            } else if (arg.startsWith("--influx-flush-ms=")) {
                influxFlushMs = Long.parseLong(arg.substring("--influx-flush-ms=".length()));
            } else if ("--influx-flush-ms".equals(arg) && i + 1 < args.length) {
                influxFlushMs = Long.parseLong(args[++i]);
            } else {
                throw new IllegalArgumentException("Unknown or incomplete argument: " + arg);
            }
        }

        String normalizedOffsets = startingOffsets.trim().toLowerCase(Locale.ROOT);
        if (!"latest".equals(normalizedOffsets)
                && !"earliest".equals(normalizedOffsets)
                && !"committed-latest".equals(normalizedOffsets)
                && !"committed-earliest".equals(normalizedOffsets)) {
            throw new IllegalArgumentException(
                    "--starting-offsets must be latest, earliest, committed-latest, or committed-earliest, got: "
                            + startingOffsets);
        }

        return new JobConfig(
                kafkaBootstrap,
                kafkaTopic,
                kafkaGroupId,
                normalizedOffsets,
                parallelism,
                outOfOrdernessSeconds,
                allowedLatenessSeconds,
                idlenessSeconds,
                checkpointIntervalMs,
                checkpointTimeoutMs,
                checkpointMinPauseMs,
                checkpointDir,
                priceChangeThreshold,
                influxUrl,
                influxOrg,
                influxBucket,
                influxHealthBucket,
                influxToken,
                influxBatchSize,
                influxFlushMs);
    }

    private static String envOrDefault(String key, String defaultValue) {
        String value = System.getenv(key);
        return (value == null || value.isBlank()) ? defaultValue : value.trim();
    }
}
