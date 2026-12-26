package com.crypto.monitor.rules;

import com.crypto.monitor.common.config.KafkaTopics;

/**
 * Runtime configuration for the MySQL-to-Kafka rule polling publisher.
 */
public record RulePublisherConfig(
        String mysqlUrl,
        String mysqlUser,
        String mysqlPassword,
        String kafkaBootstrap,
        String kafkaTopic,
        long pollIntervalMs,
        boolean runOnce) {

    public static RulePublisherConfig fromArgsAndEnv(String[] args) {
        String mysqlUrl = envOrDefault(
                "MYSQL_JDBC_URL",
                "jdbc:mysql://localhost:3306/" + envOrDefault("MYSQL_DATABASE", "crypto_monitor")
                        + "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC");
        String mysqlUser = envOrDefault("MYSQL_USER", "monitor");
        String mysqlPassword = envOrDefault("MYSQL_PASSWORD", "monitorpassword123");
        String kafkaBootstrap = envOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String kafkaTopic = envOrDefault("KAFKA_RULES_TOPIC", KafkaTopics.RULE_CHANGES);
        long pollIntervalMs = Long.parseLong(envOrDefault("RULE_PUBLISHER_POLL_INTERVAL_MS", "2000"));
        boolean runOnce = Boolean.parseBoolean(envOrDefault("RULE_PUBLISHER_RUN_ONCE", "false"));

        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if (arg.startsWith("--mysql-url=")) {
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
            } else if (arg.startsWith("--kafka-bootstrap=")) {
                kafkaBootstrap = arg.substring("--kafka-bootstrap=".length());
            } else if ("--kafka-bootstrap".equals(arg) && i + 1 < args.length) {
                kafkaBootstrap = args[++i];
            } else if (arg.startsWith("--kafka-topic=")) {
                kafkaTopic = arg.substring("--kafka-topic=".length());
            } else if ("--kafka-topic".equals(arg) && i + 1 < args.length) {
                kafkaTopic = args[++i];
            } else if (arg.startsWith("--poll-interval-ms=")) {
                pollIntervalMs = Long.parseLong(arg.substring("--poll-interval-ms=".length()));
            } else if ("--poll-interval-ms".equals(arg) && i + 1 < args.length) {
                pollIntervalMs = Long.parseLong(args[++i]);
            } else if ("--run-once".equals(arg)) {
                runOnce = true;
            } else if (arg.startsWith("--run-once=")) {
                runOnce = Boolean.parseBoolean(arg.substring("--run-once=".length()));
            } else {
                throw new IllegalArgumentException("Unknown or incomplete argument: " + arg);
            }
        }

        if (pollIntervalMs <= 0) {
            throw new IllegalArgumentException("--poll-interval-ms must be positive");
        }

        return new RulePublisherConfig(
                mysqlUrl,
                mysqlUser,
                mysqlPassword,
                kafkaBootstrap,
                kafkaTopic,
                pollIntervalMs,
                runOnce);
    }

    private static String envOrDefault(String key, String defaultValue) {
        String value = System.getenv(key);
        return (value == null || value.isBlank()) ? defaultValue : value.trim();
    }
}
