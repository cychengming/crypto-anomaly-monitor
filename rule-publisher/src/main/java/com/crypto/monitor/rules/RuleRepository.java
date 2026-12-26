package com.crypto.monitor.rules;

import com.crypto.monitor.common.model.RuleDefinition;
import java.util.List;

/**
 * Source of versioned anomaly rule definitions.
 */
@FunctionalInterface
public interface RuleRepository {

    List<RuleDefinition> loadAllRules() throws Exception;
}
