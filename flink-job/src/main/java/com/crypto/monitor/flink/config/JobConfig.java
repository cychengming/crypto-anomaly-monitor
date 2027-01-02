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
        String rulesTopic,
        String rulesGroupId,
        boolean dynamicRulesEnabled,
        Integer pinnedRuleVersion,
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
        BigDecimal volumeSurgeMultiplier,
        BigDecimal returnZScoreThreshold,
        BigDecimal vwapDeviationThreshold,
        int baselineWarmupMinutes,
        int baselineHistoryMinutes,
        long alertCooldownMs,
        boolean influxEnabled,
        String influxUrl,
        String influxOrg,
        String influxBucket,
        String influxHealthBucket,
        String influxToken,
        int influxBatchSize,
        long influxFlushMs,
        boolean mysqlEnabled,
        String mysqlUrl,
        String mysqlUser,
        String mysqlPassword,
        int mysqlBatchSize,
        long mysqlFlushMs,
        boolean redisEnabled,
        String redisHost,
        int redisPort,
        int redisTtlSeconds,
        int redisBatchSize,
        long redisFlushMs,
        String webhookUrl,
        int webhookRateLimitPerMinute,
        long webhookTimeoutMs,
        boolean onnxEnabled,
        String onnxModelPath,
        Double onnxWarnThreshold,
        Double onnxCriticalThreshold,
        long mlRegimeCooldownMs) implements Serializable {

    public static JobConfig fromArgsAndEnv(String[] args) {
        String kafkaBootstrap = envOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String kafkaTopic = envOrDefault("KAFKA_TRADES_TOPIC", KafkaTopics.AGG_TRADES);
        String kafkaGroupId = envOrDefault("KAFKA_GROUP_ID", "crypto-anomaly-monitor");
        String rulesTopic = envOrDefault("KAFKA_RULES_TOPIC", KafkaTopics.RULE_CHANGES);
        String rulesGroupId = envOrDefault("KAFKA_RULES_GROUP_ID", "crypto-anomaly-monitor-rules");
        boolean dynamicRulesEnabled = Boolean.parseBoolean(envOrDefault("DYNAMIC_RULES_ENABLED", "true"));
        String pinnedEnv = System.getenv("PINNED_RULE_VERSION");
        Integer pinnedRuleVersion = (pinnedEnv == null || pinnedEnv.isBlank())
                ? null
                : Integer.valueOf(pinnedEnv.trim());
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
        BigDecimal volumeSurgeMultiplier = new BigDecimal(envOrDefault("ALERT_VOLUME_SURGE_MULTIPLIER", "3.0"));
        BigDecimal returnZScoreThreshold = new BigDecimal(envOrDefault("ALERT_RETURN_ZSCORE_THRESHOLD", "3.0"));
        BigDecimal vwapDeviationThreshold = new BigDecimal(envOrDefault("ALERT_VWAP_DEVIATION_THRESHOLD", "0.003"));
        int baselineWarmupMinutes = Integer.parseInt(envOrDefault("BASELINE_WARMUP_MINUTES", "5"));
        int baselineHistoryMinutes = Integer.parseInt(envOrDefault("BASELINE_HISTORY_MINUTES", "60"));
        long alertCooldownMs = Long.parseLong(envOrDefault("ALERT_COOLDOWN_MS", "60000"));
        boolean influxEnabled = Boolean.parseBoolean(envOrDefault("INFLUXDB_ENABLED", "true"));
        String influxUrl = envOrDefault("INFLUXDB_URL", "http://localhost:8086");
        String influxOrg = envOrDefault("INFLUXDB_ORG", "crypto-monitor");
        String influxBucket = envOrDefault("INFLUXDB_METRICS_BUCKET", "window_metrics");
        String influxHealthBucket = envOrDefault("INFLUXDB_HEALTH_BUCKET", "pipeline_health");
        String influxToken = envOrDefault("INFLUXDB_TOKEN", "crypto-monitor-dev-token");
        int influxBatchSize = Integer.parseInt(envOrDefault("INFLUXDB_BATCH_SIZE", "50"));
        long influxFlushMs = Long.parseLong(envOrDefault("INFLUXDB_FLUSH_MS", "2000"));
        boolean mysqlEnabled = Boolean.parseBoolean(envOrDefault("MYSQL_ENABLED", "true"));
        String mysqlUrl = envOrDefault(
                "MYSQL_JDBC_URL",
                "jdbc:mysql://localhost:3306/" + envOrDefault("MYSQL_DATABASE", "crypto_monitor")
                        + "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC");
        String mysqlUser = envOrDefault("MYSQL_USER", "monitor");
        String mysqlPassword = envOrDefault("MYSQL_PASSWORD", "monitorpassword123");
        int mysqlBatchSize = Integer.parseInt(envOrDefault("MYSQL_BATCH_SIZE", "10"));
        long mysqlFlushMs = Long.parseLong(envOrDefault("MYSQL_FLUSH_MS", "1000"));
        boolean redisEnabled = Boolean.parseBoolean(envOrDefault("REDIS_ENABLED", "true"));
        String redisHost = envOrDefault("REDIS_HOST", "localhost");
        int redisPort = Integer.parseInt(envOrDefault("REDIS_PORT", "6379"));
        int redisTtlSeconds = Integer.parseInt(envOrDefault("REDIS_TTL_SECONDS", "120"));
        int redisBatchSize = Integer.parseInt(envOrDefault("REDIS_BATCH_SIZE", "50"));
        long redisFlushMs = Long.parseLong(envOrDefault("REDIS_FLUSH_MS", "1000"));
        String webhookUrl = envOrDefault("ALERT_WEBHOOK_URL", "");
        int webhookRateLimitPerMinute = Integer.parseInt(
                envOrDefault("ALERT_WEBHOOK_RATE_LIMIT_PER_MINUTE", "20"));
        long webhookTimeoutMs = Long.parseLong(envOrDefault("ALERT_WEBHOOK_TIMEOUT_MS", "3000"));
        boolean onnxEnabled = Boolean.parseBoolean(envOrDefault("ONNX_ENABLED", "true"));
        String onnxModelPath = envOrDefault("ONNX_MODEL_PATH", "");
        String onnxWarnEnv = System.getenv("ONNX_WARN_THRESHOLD");
        Double onnxWarnThreshold = (onnxWarnEnv == null || onnxWarnEnv.isBlank())
                ? null
                : Double.valueOf(onnxWarnEnv.trim());
        String onnxCritEnv = System.getenv("ONNX_CRITICAL_THRESHOLD");
        Double onnxCriticalThreshold = (onnxCritEnv == null || onnxCritEnv.isBlank())
                ? null
                : Double.valueOf(onnxCritEnv.trim());
        long mlRegimeCooldownMs = Long.parseLong(envOrDefault("ML_REGIME_COOLDOWN_MS", "120000"));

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
            } else if (arg.startsWith("--rules-topic=")) {
                rulesTopic = arg.substring("--rules-topic=".length());
            } else if ("--rules-topic".equals(arg) && i + 1 < args.length) {
                rulesTopic = args[++i];
            } else if (arg.startsWith("--rules-group-id=")) {
                rulesGroupId = arg.substring("--rules-group-id=".length());
            } else if ("--rules-group-id".equals(arg) && i + 1 < args.length) {
                rulesGroupId = args[++i];
            } else if (arg.startsWith("--dynamic-rules-enabled=")) {
                dynamicRulesEnabled = Boolean.parseBoolean(arg.substring("--dynamic-rules-enabled=".length()));
            } else if ("--dynamic-rules-enabled".equals(arg) && i + 1 < args.length) {
                dynamicRulesEnabled = Boolean.parseBoolean(args[++i]);
            } else if (arg.startsWith("--pinned-rule-version=")) {
                pinnedRuleVersion = Integer.valueOf(arg.substring("--pinned-rule-version=".length()));
            } else if ("--pinned-rule-version".equals(arg) && i + 1 < args.length) {
                pinnedRuleVersion = Integer.valueOf(args[++i]);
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
            } else if (arg.startsWith("--volume-surge-multiplier=")) {
                volumeSurgeMultiplier = new BigDecimal(arg.substring("--volume-surge-multiplier=".length()));
            } else if ("--volume-surge-multiplier".equals(arg) && i + 1 < args.length) {
                volumeSurgeMultiplier = new BigDecimal(args[++i]);
            } else if (arg.startsWith("--return-zscore-threshold=")) {
                returnZScoreThreshold = new BigDecimal(arg.substring("--return-zscore-threshold=".length()));
            } else if ("--return-zscore-threshold".equals(arg) && i + 1 < args.length) {
                returnZScoreThreshold = new BigDecimal(args[++i]);
            } else if (arg.startsWith("--vwap-deviation-threshold=")) {
                vwapDeviationThreshold = new BigDecimal(arg.substring("--vwap-deviation-threshold=".length()));
            } else if ("--vwap-deviation-threshold".equals(arg) && i + 1 < args.length) {
                vwapDeviationThreshold = new BigDecimal(args[++i]);
            } else if (arg.startsWith("--baseline-warmup-minutes=")) {
                baselineWarmupMinutes = Integer.parseInt(arg.substring("--baseline-warmup-minutes=".length()));
            } else if ("--baseline-warmup-minutes".equals(arg) && i + 1 < args.length) {
                baselineWarmupMinutes = Integer.parseInt(args[++i]);
            } else if (arg.startsWith("--baseline-history-minutes=")) {
                baselineHistoryMinutes = Integer.parseInt(arg.substring("--baseline-history-minutes=".length()));
            } else if ("--baseline-history-minutes".equals(arg) && i + 1 < args.length) {
                baselineHistoryMinutes = Integer.parseInt(args[++i]);
            } else if (arg.startsWith("--alert-cooldown-ms=")) {
                alertCooldownMs = Long.parseLong(arg.substring("--alert-cooldown-ms=".length()));
            } else if ("--alert-cooldown-ms".equals(arg) && i + 1 < args.length) {
                alertCooldownMs = Long.parseLong(args[++i]);
            } else if (arg.startsWith("--influx-enabled=")) {
                influxEnabled = Boolean.parseBoolean(arg.substring("--influx-enabled=".length()));
            } else if ("--influx-enabled".equals(arg) && i + 1 < args.length) {
                influxEnabled = Boolean.parseBoolean(args[++i]);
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
            } else if (arg.startsWith("--mysql-enabled=")) {
                mysqlEnabled = Boolean.parseBoolean(arg.substring("--mysql-enabled=".length()));
            } else if ("--mysql-enabled".equals(arg) && i + 1 < args.length) {
                mysqlEnabled = Boolean.parseBoolean(args[++i]);
            } else if (arg.startsWith("--mysql-url=")) {
                mysqlUrl = arg.substring("--mysql-url=".length());
            } else if ("--mysql-url".equals(arg) && i + 1 < args.length) {
                mysqlUrl = args[++i];
            } else if (arg.startsWith("--mysql-user=")) {
                mysqlUser = arg.substring("--mysql-user=".length());
            } else if ("--mysql-user".equals(arg) && i + 1 < args.length) {
                mysqlUser = args[++i];
            } else if (arg.startsWith("--mysql-password=")) {
                mysqlPassword = arg.substring("--mysql-password=".length());
            } else if ("--mysql-password".equals(arg) && i + 1 < args.length) {
                mysqlPassword = args[++i];
            } else if (arg.startsWith("--mysql-batch-size=")) {
                mysqlBatchSize = Integer.parseInt(arg.substring("--mysql-batch-size=".length()));
            } else if ("--mysql-batch-size".equals(arg) && i + 1 < args.length) {
                mysqlBatchSize = Integer.parseInt(args[++i]);
            } else if (arg.startsWith("--mysql-flush-ms=")) {
                mysqlFlushMs = Long.parseLong(arg.substring("--mysql-flush-ms=".length()));
            } else if ("--mysql-flush-ms".equals(arg) && i + 1 < args.length) {
                mysqlFlushMs = Long.parseLong(args[++i]);
            } else if (arg.startsWith("--redis-enabled=")) {
                redisEnabled = Boolean.parseBoolean(arg.substring("--redis-enabled=".length()));
            } else if ("--redis-enabled".equals(arg) && i + 1 < args.length) {
                redisEnabled = Boolean.parseBoolean(args[++i]);
            } else if (arg.startsWith("--redis-host=")) {
                redisHost = arg.substring("--redis-host=".length());
            } else if ("--redis-host".equals(arg) && i + 1 < args.length) {
                redisHost = args[++i];
            } else if (arg.startsWith("--redis-port=")) {
                redisPort = Integer.parseInt(arg.substring("--redis-port=".length()));
            } else if ("--redis-port".equals(arg) && i + 1 < args.length) {
                redisPort = Integer.parseInt(args[++i]);
            } else if (arg.startsWith("--redis-ttl-seconds=")) {
                redisTtlSeconds = Integer.parseInt(arg.substring("--redis-ttl-seconds=".length()));
            } else if ("--redis-ttl-seconds".equals(arg) && i + 1 < args.length) {
                redisTtlSeconds = Integer.parseInt(args[++i]);
            } else if (arg.startsWith("--redis-batch-size=")) {
                redisBatchSize = Integer.parseInt(arg.substring("--redis-batch-size=".length()));
            } else if ("--redis-batch-size".equals(arg) && i + 1 < args.length) {
                redisBatchSize = Integer.parseInt(args[++i]);
            } else if (arg.startsWith("--redis-flush-ms=")) {
                redisFlushMs = Long.parseLong(arg.substring("--redis-flush-ms=".length()));
            } else if ("--redis-flush-ms".equals(arg) && i + 1 < args.length) {
                redisFlushMs = Long.parseLong(args[++i]);
            } else if (arg.startsWith("--webhook-url=")) {
                webhookUrl = arg.substring("--webhook-url=".length());
            } else if ("--webhook-url".equals(arg) && i + 1 < args.length) {
                webhookUrl = args[++i];
            } else if (arg.startsWith("--webhook-rate-limit-per-minute=")) {
                webhookRateLimitPerMinute = Integer.parseInt(
                        arg.substring("--webhook-rate-limit-per-minute=".length()));
            } else if ("--webhook-rate-limit-per-minute".equals(arg) && i + 1 < args.length) {
                webhookRateLimitPerMinute = Integer.parseInt(args[++i]);
            } else if (arg.startsWith("--webhook-timeout-ms=")) {
                webhookTimeoutMs = Long.parseLong(arg.substring("--webhook-timeout-ms=".length()));
            } else if ("--webhook-timeout-ms".equals(arg) && i + 1 < args.length) {
                webhookTimeoutMs = Long.parseLong(args[++i]);
            } else if (arg.startsWith("--onnx-enabled=")) {
                onnxEnabled = Boolean.parseBoolean(arg.substring("--onnx-enabled=".length()));
            } else if ("--onnx-enabled".equals(arg) && i + 1 < args.length) {
                onnxEnabled = Boolean.parseBoolean(args[++i]);
            } else if (arg.startsWith("--onnx-model-path=")) {
                onnxModelPath = arg.substring("--onnx-model-path=".length());
            } else if ("--onnx-model-path".equals(arg) && i + 1 < args.length) {
                onnxModelPath = args[++i];
            } else if (arg.startsWith("--onnx-warn-threshold=")) {
                onnxWarnThreshold = Double.valueOf(arg.substring("--onnx-warn-threshold=".length()));
            } else if ("--onnx-warn-threshold".equals(arg) && i + 1 < args.length) {
                onnxWarnThreshold = Double.valueOf(args[++i]);
            } else if (arg.startsWith("--onnx-critical-threshold=")) {
                onnxCriticalThreshold = Double.valueOf(arg.substring("--onnx-critical-threshold=".length()));
            } else if ("--onnx-critical-threshold".equals(arg) && i + 1 < args.length) {
                onnxCriticalThreshold = Double.valueOf(args[++i]);
            } else if (arg.startsWith("--ml-regime-cooldown-ms=")) {
                mlRegimeCooldownMs = Long.parseLong(arg.substring("--ml-regime-cooldown-ms=".length()));
            } else if ("--ml-regime-cooldown-ms".equals(arg) && i + 1 < args.length) {
                mlRegimeCooldownMs = Long.parseLong(args[++i]);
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
                rulesTopic,
                rulesGroupId,
                dynamicRulesEnabled,
                pinnedRuleVersion,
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
                volumeSurgeMultiplier,
                returnZScoreThreshold,
                vwapDeviationThreshold,
                baselineWarmupMinutes,
                baselineHistoryMinutes,
                alertCooldownMs,
                influxEnabled,
                influxUrl,
                influxOrg,
                influxBucket,
                influxHealthBucket,
                influxToken,
                influxBatchSize,
                influxFlushMs,
                mysqlEnabled,
                mysqlUrl,
                mysqlUser,
                mysqlPassword,
                mysqlBatchSize,
                mysqlFlushMs,
                redisEnabled,
                redisHost,
                redisPort,
                redisTtlSeconds,
                redisBatchSize,
                redisFlushMs,
                webhookUrl,
                webhookRateLimitPerMinute,
                webhookTimeoutMs,
                onnxEnabled,
                onnxModelPath,
                onnxWarnThreshold,
                onnxCriticalThreshold,
                mlRegimeCooldownMs);
    }

    private static String envOrDefault(String key, String defaultValue) {
        String value = System.getenv(key);
        return (value == null || value.isBlank()) ? defaultValue : value.trim();
    }
}
