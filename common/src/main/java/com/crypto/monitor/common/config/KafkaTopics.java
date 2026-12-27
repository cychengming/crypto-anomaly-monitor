package com.crypto.monitor.common.config;

/**
 * Shared Kafka topic names used across collector, Flink job, and rule publisher.
 */
public final class KafkaTopics {

    public static final String AGG_TRADES = "agg-trades";
    public static final String RULE_CHANGES = "rule-changes";
    public static final String AGG_TRADES_REPLAY = "agg-trades-replay";
    public static final String SIMULATED_ORDERS = "simulated-orders";
    public static final String SIMULATED_FILLS = "simulated-fills";
    public static final String RISK_COMMANDS = "risk-commands";
    public static final String RISK_AUDIT = "risk-audit";

    private KafkaTopics() {
    }
}
