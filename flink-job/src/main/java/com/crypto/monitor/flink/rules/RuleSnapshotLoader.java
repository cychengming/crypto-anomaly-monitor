package com.crypto.monitor.flink.rules;

import com.crypto.monitor.common.model.RuleDefinition;
import java.io.Serializable;
import java.util.Map;

/**
 * Cold-start fallback rule snapshot loader invoked inside {@code KeyedBroadcastProcessFunction.open()}.
 */
@FunctionalInterface
public interface RuleSnapshotLoader extends Serializable {

    Map<String, RuleDefinition> loadInitialRules() throws Exception;
}
