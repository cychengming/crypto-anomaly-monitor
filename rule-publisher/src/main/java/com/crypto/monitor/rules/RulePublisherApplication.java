package com.crypto.monitor.rules;

import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stage 4 MySQL-to-Kafka dynamic rule synchronization service.
 */
public final class RulePublisherApplication {

    private static final Logger LOG = LoggerFactory.getLogger(RulePublisherApplication.class);

    private RulePublisherApplication() {
    }

    public static void main(String[] args) throws Exception {
        RulePublisherConfig config = RulePublisherConfig.fromArgsAndEnv(args);
        RuleRepository repository = new MySqlRuleRepository(
                config.mysqlUrl(),
                config.mysqlUser(),
                config.mysqlPassword());

        AtomicBoolean stopRequested = new AtomicBoolean(false);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> stopRequested.set(true), "rule-publisher-shutdown"));

        LOG.info(
                "Starting rule-publisher (mysqlUrl={}, kafkaBootstrap={}, topic={}, pollIntervalMs={}, runOnce={})",
                config.mysqlUrl(),
                config.kafkaBootstrap(),
                config.kafkaTopic(),
                config.pollIntervalMs(),
                config.runOnce());

        try (RuleChangePublisher publisher = new KafkaRuleChangePublisher(
                config.kafkaBootstrap(),
                config.kafkaTopic())) {
            RulePollingPublisher pollingPublisher = new RulePollingPublisher(repository, publisher);
            if (config.runOnce()) {
                int published = pollingPublisher.pollOnce();
                LOG.info("Completed one-shot rule sync (published={} rule(s))", published);
            } else {
                pollingPublisher.runLoop(stopRequested, config.pollIntervalMs());
            }
        }
    }
}
