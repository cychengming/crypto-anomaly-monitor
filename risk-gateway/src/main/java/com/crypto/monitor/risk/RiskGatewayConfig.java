package com.crypto.monitor.risk;

import com.crypto.monitor.common.config.KafkaTopics;

/**
 * Runtime configuration for the Stage 6 Simulated Risk Gateway ({@code --mode=serve|simulate}).
 */
public record RiskGatewayConfig(
        String mode,
        int port,
        String kafkaBootstrap,
        String ordersTopic,
        String fillsTopic,
        String commandsTopic,
        String auditTopic,
        String mysqlUrl,
        String mysqlUser,
        String mysqlPassword,
        String redisHost,
        int redisPort,
        long maxMarkAgeMs,
        long autoFillDelayMs,
        long reconcileIntervalMs,
        String gatewayUrl,
        long simIntervalMs,
        String simScenario,
        String haStateStore,
        String auditStoreMode,
        int auditBatchSize,
        long auditFlushIntervalMs,
        int httpThreads) {

    public static RiskGatewayConfig fromArgsAndEnv(String[] args) {
        String mode = envOrDefault("RISK_GATEWAY_MODE", "serve");
        int port = Integer.parseInt(envOrDefault("RISK_GATEWAY_PORT", "8088"));
        String kafkaBootstrap = envOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String ordersTopic = envOrDefault("KAFKA_SIM_ORDERS_TOPIC", KafkaTopics.SIMULATED_ORDERS);
        String fillsTopic = envOrDefault("KAFKA_SIM_FILLS_TOPIC", KafkaTopics.SIMULATED_FILLS);
        String commandsTopic = envOrDefault("KAFKA_RISK_COMMANDS_TOPIC", KafkaTopics.RISK_COMMANDS);
        String auditTopic = envOrDefault("KAFKA_RISK_AUDIT_TOPIC", KafkaTopics.RISK_AUDIT);
        String mysqlUrl = envOrDefault(
                "MYSQL_JDBC_URL",
                "jdbc:mysql://localhost:3306/" + envOrDefault("MYSQL_DATABASE", "crypto_monitor")
                        + "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC");
        String mysqlUser = envOrDefault("MYSQL_USER", "monitor");
        String mysqlPassword = envOrDefault("MYSQL_PASSWORD", "monitorpassword123");
        String redisHost = envOrDefault("REDIS_HOST", "localhost");
        int redisPort = Integer.parseInt(envOrDefault("REDIS_PORT", "6379"));
        long maxMarkAgeMs = Long.parseLong(envOrDefault("RISK_MAX_MARK_AGE_MS", "120000"));
        long autoFillDelayMs = Long.parseLong(envOrDefault("RISK_AUTO_FILL_DELAY_MS", "500"));
        long reconcileIntervalMs = Long.parseLong(envOrDefault("RISK_RECONCILE_INTERVAL_MS", "15000"));
        String gatewayUrl = envOrDefault("RISK_GATEWAY_URL", "http://localhost:8088");
        long simIntervalMs = Long.parseLong(envOrDefault("RISK_SIM_INTERVAL_MS", "2000"));
        String simScenario = envOrDefault("RISK_SIM_SCENARIO", "mixed");
        String haStateStore = envOrDefault("RISK_HA_STATE_STORE", "redis");
        String auditStoreMode = envOrDefault("RISK_AUDIT_STORE", "kafka");
        int auditBatchSize = Integer.parseInt(envOrDefault("RISK_AUDIT_BATCH_SIZE", "100"));
        long auditFlushIntervalMs = Long.parseLong(envOrDefault("RISK_AUDIT_FLUSH_INTERVAL_MS", "50"));
        int httpThreads = Integer.parseInt(envOrDefault("RISK_HTTP_THREADS", "32"));

        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if (arg.startsWith("--mode=")) {
                mode = arg.substring("--mode=".length());
            } else if ("--mode".equals(arg) && i + 1 < args.length) {
                mode = args[++i];
            } else if (arg.startsWith("--port=")) {
                port = Integer.parseInt(arg.substring("--port=".length()));
            } else if ("--port".equals(arg) && i + 1 < args.length) {
                port = Integer.parseInt(args[++i]);
            } else if (arg.startsWith("--kafka-bootstrap=")) {
                kafkaBootstrap = arg.substring("--kafka-bootstrap=".length());
            } else if ("--kafka-bootstrap".equals(arg) && i + 1 < args.length) {
                kafkaBootstrap = args[++i];
            } else if (arg.startsWith("--audit-topic=")) {
                auditTopic = arg.substring("--audit-topic=".length());
            } else if ("--audit-topic".equals(arg) && i + 1 < args.length) {
                auditTopic = args[++i];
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
            } else if (arg.startsWith("--redis-host=")) {
                redisHost = arg.substring("--redis-host=".length());
            } else if ("--redis-host".equals(arg) && i + 1 < args.length) {
                redisHost = args[++i];
            } else if (arg.startsWith("--redis-port=")) {
                redisPort = Integer.parseInt(arg.substring("--redis-port=".length()));
            } else if ("--redis-port".equals(arg) && i + 1 < args.length) {
                redisPort = Integer.parseInt(args[++i]);
            } else if (arg.startsWith("--max-mark-age-ms=")) {
                maxMarkAgeMs = Long.parseLong(arg.substring("--max-mark-age-ms=".length()));
            } else if ("--max-mark-age-ms".equals(arg) && i + 1 < args.length) {
                maxMarkAgeMs = Long.parseLong(args[++i]);
            } else if (arg.startsWith("--auto-fill-delay-ms=")) {
                autoFillDelayMs = Long.parseLong(arg.substring("--auto-fill-delay-ms=".length()));
            } else if ("--auto-fill-delay-ms".equals(arg) && i + 1 < args.length) {
                autoFillDelayMs = Long.parseLong(args[++i]);
            } else if (arg.startsWith("--reconcile-interval-ms=")) {
                reconcileIntervalMs = Long.parseLong(arg.substring("--reconcile-interval-ms=".length()));
            } else if ("--reconcile-interval-ms".equals(arg) && i + 1 < args.length) {
                reconcileIntervalMs = Long.parseLong(args[++i]);
            } else if (arg.startsWith("--gateway-url=")) {
                gatewayUrl = arg.substring("--gateway-url=".length());
            } else if ("--gateway-url".equals(arg) && i + 1 < args.length) {
                gatewayUrl = args[++i];
            } else if (arg.startsWith("--sim-interval-ms=")) {
                simIntervalMs = Long.parseLong(arg.substring("--sim-interval-ms=".length()));
            } else if ("--sim-interval-ms".equals(arg) && i + 1 < args.length) {
                simIntervalMs = Long.parseLong(args[++i]);
            } else if (arg.startsWith("--sim-scenario=")) {
                simScenario = arg.substring("--sim-scenario=".length());
            } else if ("--sim-scenario".equals(arg) && i + 1 < args.length) {
                simScenario = args[++i];
            } else if (arg.startsWith("--ha-state-store=")) {
                haStateStore = arg.substring("--ha-state-store=".length());
            } else if ("--ha-state-store".equals(arg) && i + 1 < args.length) {
                haStateStore = args[++i];
            } else if (arg.startsWith("--audit-store=")) {
                auditStoreMode = arg.substring("--audit-store=".length());
            } else if ("--audit-store".equals(arg) && i + 1 < args.length) {
                auditStoreMode = args[++i];
            } else if (arg.startsWith("--audit-batch-size=")) {
                auditBatchSize = Integer.parseInt(arg.substring("--audit-batch-size=".length()));
            } else if ("--audit-batch-size".equals(arg) && i + 1 < args.length) {
                auditBatchSize = Integer.parseInt(args[++i]);
            } else if (arg.startsWith("--audit-flush-interval-ms=")) {
                auditFlushIntervalMs = Long.parseLong(arg.substring("--audit-flush-interval-ms=".length()));
            } else if ("--audit-flush-interval-ms".equals(arg) && i + 1 < args.length) {
                auditFlushIntervalMs = Long.parseLong(args[++i]);
            } else if (arg.startsWith("--http-threads=")) {
                httpThreads = Integer.parseInt(arg.substring("--http-threads=".length()));
            } else if ("--http-threads".equals(arg) && i + 1 < args.length) {
                httpThreads = Integer.parseInt(args[++i]);
            } else {
                throw new IllegalArgumentException("Unknown or incomplete argument: " + arg);
            }
        }

        return new RiskGatewayConfig(
                mode.trim(),
                port,
                kafkaBootstrap,
                ordersTopic,
                fillsTopic,
                commandsTopic,
                auditTopic,
                mysqlUrl,
                mysqlUser,
                mysqlPassword,
                redisHost,
                redisPort,
                maxMarkAgeMs,
                autoFillDelayMs,
                reconcileIntervalMs,
                gatewayUrl,
                simIntervalMs,
                simScenario.trim(),
                haStateStore.trim(),
                auditStoreMode.trim(),
                auditBatchSize,
                auditFlushIntervalMs,
                httpThreads);
    }

    private static String envOrDefault(String key, String defaultValue) {
        String value = System.getenv(key);
        return (value == null || value.isBlank()) ? defaultValue : value.trim();
    }
}
