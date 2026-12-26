package com.crypto.monitor.flink.rules;

import com.crypto.monitor.common.model.RuleDefinition;
import java.math.BigDecimal;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Serializable in-memory {@link RuleSnapshotLoader} used for unit tests and static/pinned rule evaluation.
 */
public final class StaticRuleSnapshotLoader implements RuleSnapshotLoader {

    private static final long serialVersionUID = 1L;

    private final RuleDefinition[] rules;

    public StaticRuleSnapshotLoader(Map<String, RuleDefinition> rules) {
        this.rules = (rules == null || rules.isEmpty())
                ? new RuleDefinition[0]
                : rules.values().toArray(RuleDefinition[]::new);
    }

    public static StaticRuleSnapshotLoader fixedMoveOnly(BigDecimal threshold, long cooldownMs) {
        Map<String, RuleDefinition> defaults = new LinkedHashMap<>();
        defaults.put(
                RuleDefinition.ruleKeyFor(RuleDefinition.WILDCARD_SYMBOL, RuleDefinition.FIXED_PRICE_MOVE_1M),
                new RuleDefinition(
                        RuleDefinition.ruleKeyFor(RuleDefinition.WILDCARD_SYMBOL, RuleDefinition.FIXED_PRICE_MOVE_1M),
                        RuleDefinition.WILDCARD_SYMBOL,
                        RuleDefinition.FIXED_PRICE_MOVE_1M,
                        1,
                        true,
                        threshold,
                        cooldownMs,
                        0L));
        return new StaticRuleSnapshotLoader(defaults);
    }

    public static Map<String, RuleDefinition> defaultAllRules(
            BigDecimal priceChangeThreshold,
            BigDecimal volumeSurgeMultiplier,
            BigDecimal returnZScoreThreshold,
            BigDecimal vwapDeviationThreshold,
            long cooldownMs) {
        Map<String, RuleDefinition> defaults = new LinkedHashMap<>();
        putWildcard(defaults, RuleDefinition.FIXED_PRICE_MOVE_1M, priceChangeThreshold, cooldownMs);
        putWildcard(defaults, RuleDefinition.VOLUME_SURGE_1M, volumeSurgeMultiplier, cooldownMs);
        putWildcard(defaults, RuleDefinition.RETURN_ZSCORE_1M, returnZScoreThreshold, cooldownMs);
        putWildcard(defaults, RuleDefinition.VWAP_DEVIATION_1M, vwapDeviationThreshold, cooldownMs);
        return defaults;
    }

    private static void putWildcard(
            Map<String, RuleDefinition> map,
            String ruleName,
            BigDecimal threshold,
            long cooldownMs) {
        if (threshold == null) {
            return;
        }
        String key = RuleDefinition.ruleKeyFor(RuleDefinition.WILDCARD_SYMBOL, ruleName);
        map.put(key, new RuleDefinition(
                key,
                RuleDefinition.WILDCARD_SYMBOL,
                ruleName,
                1,
                true,
                threshold,
                cooldownMs,
                0L));
    }

    @Override
    public Map<String, RuleDefinition> loadInitialRules() {
        Map<String, RuleDefinition> copy = new LinkedHashMap<>();
        for (RuleDefinition rule : rules) {
            if (rule != null && rule.getRuleKey() != null) {
                copy.put(rule.getRuleKey(), rule);
            }
        }
        return copy;
    }
}
