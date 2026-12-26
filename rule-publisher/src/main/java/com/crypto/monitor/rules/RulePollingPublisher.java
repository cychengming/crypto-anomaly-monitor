package com.crypto.monitor.rules;

import com.crypto.monitor.common.model.RuleDefinition;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Polls MySQL rule versions and publishes new or updated rules to Kafka without duplicate noise.
 */
public final class RulePollingPublisher {

    private static final Logger LOG = LoggerFactory.getLogger(RulePollingPublisher.class);

    private final RuleRepository repository;
    private final RuleChangePublisher publisher;
    private final Map<String, Integer> lastPublishedVersionByKey = new HashMap<>();

    public RulePollingPublisher(RuleRepository repository, RuleChangePublisher publisher) {
        this.repository = Objects.requireNonNull(repository, "repository");
        this.publisher = Objects.requireNonNull(publisher, "publisher");
    }

    public int pollOnce() throws Exception {
        List<RuleDefinition> rules = repository.loadAllRules();
        int publishedCount = 0;

        for (RuleDefinition rule : rules) {
            if (rule == null || rule.getRuleKey() == null) {
                continue;
            }
            Integer previousVersion = lastPublishedVersionByKey.get(rule.getRuleKey());
            if (previousVersion == null || rule.getRuleVersion() > previousVersion) {
                publisher.publish(rule);
                lastPublishedVersionByKey.put(rule.getRuleKey(), rule.getRuleVersion());
                publishedCount++;
                LOG.info(
                        "Published rule update key={} version={} enabled={} threshold={} cooldownMs={}",
                        rule.getRuleKey(),
                        rule.getRuleVersion(),
                        rule.isEnabled(),
                        rule.getThresholdValue(),
                        rule.getCooldownMs());
            }
        }
        return publishedCount;
    }

    public void runLoop(AtomicBoolean stopRequested, long pollIntervalMs) throws InterruptedException {
        while (!stopRequested.get()) {
            try {
                pollOnce();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                LOG.warn("Rule poll cycle failed; retrying in {} ms: {}", pollIntervalMs, e.getMessage());
            }

            long remaining = pollIntervalMs;
            while (remaining > 0 && !stopRequested.get()) {
                long sleepSlice = Math.min(remaining, 250L);
                Thread.sleep(sleepSlice);
                remaining -= sleepSlice;
            }
        }
    }
}
