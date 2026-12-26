package com.crypto.monitor.rules;

import com.crypto.monitor.common.model.RuleDefinition;

/**
 * Sink abstraction for publishing rule version snapshots.
 */
public interface RuleChangePublisher extends AutoCloseable {

    void publish(RuleDefinition rule) throws Exception;

    @Override
    default void close() {
    }
}
