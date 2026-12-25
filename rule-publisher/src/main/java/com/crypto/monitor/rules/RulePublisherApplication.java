package com.crypto.monitor.rules;

import com.crypto.monitor.common.config.KafkaTopics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stage 0 skeleton for the dynamic rule-publisher service.
 *
 * <p>In Stage 4 this polls versioned MySQL rules and publishes snapshots to the compacted Kafka topic.
 */
public final class RulePublisherApplication {

    private static final Logger LOG = LoggerFactory.getLogger(RulePublisherApplication.class);

    private RulePublisherApplication() {
    }

    public static void main(String[] args) {
        LOG.info(
                "Rule publisher Stage 0 skeleton ready (target Kafka topic: {}). MySQL polling is added in Stage 4.",
                KafkaTopics.RULE_CHANGES);
    }
}
