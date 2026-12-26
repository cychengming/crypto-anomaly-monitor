package com.crypto.monitor.flink.rules;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.model.RuleDefinition;
import com.crypto.monitor.common.model.SymbolFeatureSnapshot;
import com.crypto.monitor.common.model.ThresholdAlert;
import com.crypto.monitor.common.model.WindowMetric;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.streaming.util.KeyedBroadcastOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.Test;

class AdaptiveRuleEvaluationHarnessTest {

    private static final long BASE_MINUTE = 1_735_100_040_000L; // Exact 60_000 ms multiple (1735100040000 % 60000 == 0)

    @Test
    void maintainsMinuteBoundaryBaselinesIdempotentlyComputes5m15mFeaturesAndEscalatesCombinedAlerts()
            throws Exception {
        Map<String, RuleDefinition> initialRules = StaticRuleSnapshotLoader.defaultAllRules(
                new BigDecimal("0.02"),
                new BigDecimal("3.0"),
                new BigDecimal("3.0"),
                new BigDecimal("0.01"),
                60_000L);

        AdaptiveRuleEvaluationFunction function = new AdaptiveRuleEvaluationFunction(
                new StaticRuleSnapshotLoader(initialRules),
                5,
                60,
                null);

        try (KeyedBroadcastOperatorTestHarness<String, WindowMetric, RuleDefinition, ThresholdAlert> harness =
                     ProcessFunctionTestHarnesses.forKeyedBroadcastProcessFunction(
                             function,
                             WindowMetric::getSymbol,
                             BasicTypeInfo.STRING_TYPE_INFO,
                             AdaptiveRuleEvaluationFunction.RULES_BROADCAST_DESCRIPTOR)) {
            harness.open();

            // Feed 16 minute-boundary windows + non-boundary 10s slides (which must NOT enter minute baseline)
            for (int m = 0; m < 16; m++) {
                long minuteEnd = BASE_MINUTE + m * 60_000L;
                double alternatingMove = (m % 2 == 0) ? 0.001 : -0.0005;
                double price = 100.0 + m * 0.25 + alternatingMove * 100.0;
                double vwap = price - 0.05;
                harness.processElement(
                        metric("BTCUSDT", minuteEnd, price, vwap, alternatingMove, 10.0),
                        minuteEnd);

                // Non-boundary 10s slide with huge volume (1000.0) that must NOT pollute 1m baseline state
                harness.processElement(
                        metric("BTCUSDT", minuteEnd + 10_000L, price, vwap, 0.0, 1000.0),
                        minuteEnd + 10_000L);
            }

            // Re-fire minute 0 with a late update: updates minute 0 price idempotently without inflating count
            long minute0 = BASE_MINUTE;
            harness.processElement(metric("BTCUSDT", minute0, 100.00, 99.95, 0.0, 10.0), BASE_MINUTE + 970_000L);

            // Window at minute 16: normal price, 5m and 15m changes must reflect minute 11 and minute 1!
            long minute16 = BASE_MINUTE + 16 * 60_000L;
            harness.processElement(metric("BTCUSDT", minute16, 120.00, 118.00, 0.03, 50.0), minute16);

            List<SymbolFeatureSnapshot> snapshots = harness.getSideOutput(
                    AdaptiveRuleEvaluationFunction.FEATURE_SNAPSHOT_TAG)
                    .stream()
                    .map(record -> record.getValue())
                    .toList();

            SymbolFeatureSnapshot latestSnapshot = snapshots.get(snapshots.size() - 1);
            assertThat(latestSnapshot.getEventTime()).isEqualTo(minute16);
            assertThat(latestSnapshot.getVolumeBaselineMean()).isEqualByComparingTo("10.00000000");
            assertThat(latestSnapshot.getPriceChange5m()).isNotNull();
            assertThat(latestSnapshot.getPriceChange15m()).isNotNull();

            List<ThresholdAlert> alerts = harness.extractOutputValues().stream()
                    .filter(a -> a.getWindowEnd() == minute16)
                    .toList();

            // Fixed price move (0.03 > 0.02), return z-score, VWAP dev (2/118 > 0.01), and volume surge (50/10=5 > 3)
            // Combined price + volume anomaly must escalate all triggered alerts at minute16 to CRITICAL!
            assertThat(alerts)
                    .extracting(ThresholdAlert::getRuleName)
                    .containsExactlyInAnyOrder(
                            RuleDefinition.FIXED_PRICE_MOVE_1M,
                            RuleDefinition.RETURN_ZSCORE_1M,
                            RuleDefinition.VWAP_DEVIATION_1M,
                            RuleDefinition.VOLUME_SURGE_1M);
            assertThat(alerts).allMatch(a -> "CRITICAL".equals(a.getSeverity()));
        }
    }

    @Test
    void usesOpenFallbackBeforeBroadcastIgnoresOlderVersionsAndAppliesHotSwaps() throws Exception {
        Map<String, RuleDefinition> fallback = Map.of(
                RuleDefinition.ruleKeyFor(RuleDefinition.WILDCARD_SYMBOL, RuleDefinition.FIXED_PRICE_MOVE_1M),
                new RuleDefinition(
                        "*:FIXED_PRICE_MOVE_1M",
                        "*",
                        RuleDefinition.FIXED_PRICE_MOVE_1M,
                        2,
                        true,
                        new BigDecimal("0.010"),
                        45_000L,
                        1000L));

        AdaptiveRuleEvaluationFunction function = new AdaptiveRuleEvaluationFunction(
                new StaticRuleSnapshotLoader(fallback),
                5,
                60,
                null);

        try (KeyedBroadcastOperatorTestHarness<String, WindowMetric, RuleDefinition, ThresholdAlert> harness =
                     ProcessFunctionTestHarnesses.forKeyedBroadcastProcessFunction(
                             function,
                             WindowMetric::getSymbol,
                             BasicTypeInfo.STRING_TYPE_INFO,
                             AdaptiveRuleEvaluationFunction.RULES_BROADCAST_DESCRIPTOR)) {
            harness.open();

            // Before any broadcast arrives, open() fallback rule (v2, threshold 0.010) must apply
            harness.processElement(metric("ETHUSDT", BASE_MINUTE, 3000.0, 3000.0, 0.008, 5.0), BASE_MINUTE);
            harness.processElement(metric("ETHUSDT", BASE_MINUTE + 10_000L, 3036.0, 3036.0, 0.012, 5.0), BASE_MINUTE + 10_000L);

            // Older broadcast version (v1) must NOT override open() v2 rule
            harness.processBroadcastElement(new RuleDefinition(
                    "*:FIXED_PRICE_MOVE_1M",
                    "*",
                    RuleDefinition.FIXED_PRICE_MOVE_1M,
                    1,
                    true,
                    new BigDecimal("0.001"),
                    10_000L,
                    500L), BASE_MINUTE + 15_000L);
            harness.processElement(metric("ETHUSDT", BASE_MINUTE + 20_000L, 3015.0, 3015.0, 0.005, 5.0), BASE_MINUTE + 20_000L);

            // Newer broadcast version (v3, lowered threshold 0.004) must take effect immediately
            harness.processBroadcastElement(new RuleDefinition(
                    "*:FIXED_PRICE_MOVE_1M",
                    "*",
                    RuleDefinition.FIXED_PRICE_MOVE_1M,
                    3,
                    true,
                    new BigDecimal("0.004"),
                    30_000L,
                    2000L), BASE_MINUTE + 25_000L);
            harness.processElement(metric("ETHUSDT", BASE_MINUTE + 30_000L, 3015.0, 3015.0, 0.005, 5.0), BASE_MINUTE + 30_000L);

            List<ThresholdAlert> alerts = harness.extractOutputValues();
            assertThat(alerts).hasSize(2);

            assertThat(alerts.get(0).getWindowEnd()).isEqualTo(BASE_MINUTE + 10_000L);
            assertThat(alerts.get(0).getRuleVersion()).isEqualTo(2);
            assertThat(alerts.get(0).getCooldownMs()).isEqualTo(45_000L);

            assertThat(alerts.get(1).getWindowEnd()).isEqualTo(BASE_MINUTE + 30_000L);
            assertThat(alerts.get(1).getRuleVersion()).isEqualTo(3);
            assertThat(alerts.get(1).getCooldownMs()).isEqualTo(30_000L);
        }
    }

    @Test
    void pinnedRuleVersionIgnoresBroadcastUpdates() throws Exception {
        Map<String, RuleDefinition> fallback = StaticRuleSnapshotLoader.fixedMoveOnly(
                new BigDecimal("0.010"), 60_000L).loadInitialRules();

        AdaptiveRuleEvaluationFunction function = new AdaptiveRuleEvaluationFunction(
                new StaticRuleSnapshotLoader(fallback),
                5,
                60,
                7);

        try (KeyedBroadcastOperatorTestHarness<String, WindowMetric, RuleDefinition, ThresholdAlert> harness =
                     ProcessFunctionTestHarnesses.forKeyedBroadcastProcessFunction(
                             function,
                             WindowMetric::getSymbol,
                             BasicTypeInfo.STRING_TYPE_INFO,
                             AdaptiveRuleEvaluationFunction.RULES_BROADCAST_DESCRIPTOR)) {
            harness.open();

            harness.processBroadcastElement(new RuleDefinition(
                    "*:FIXED_PRICE_MOVE_1M",
                    "*",
                    RuleDefinition.FIXED_PRICE_MOVE_1M,
                    99,
                    true,
                    new BigDecimal("0.001"),
                    10_000L,
                    5000L), BASE_MINUTE);

            // 0.005 should NOT fire against pinned 0.010 threshold even after v99 broadcast
            harness.processElement(metric("BTCUSDT", BASE_MINUTE + 10_000L, 50000.0, 50000.0, 0.005, 5.0), BASE_MINUTE + 10_000L);
            harness.processElement(metric("BTCUSDT", BASE_MINUTE + 20_000L, 50600.0, 50600.0, 0.012, 5.0), BASE_MINUTE + 20_000L);

            List<ThresholdAlert> alerts = harness.extractOutputValues();
            assertThat(alerts).hasSize(1);
            assertThat(alerts.get(0).getRuleVersion()).isEqualTo(7);
            assertThat(alerts.get(0).getThreshold()).isEqualByComparingTo("0.010");
        }
    }

    private static WindowMetric metric(
            String symbol,
            long windowEnd,
            double lastPrice,
            double vwap,
            double priceChange,
            double volume) {
        return new WindowMetric(
                symbol,
                "1m",
                windowEnd - 60_000L,
                windowEnd,
                windowEnd + 500L,
                BigDecimal.valueOf(lastPrice),
                BigDecimal.valueOf(lastPrice),
                BigDecimal.valueOf(lastPrice),
                BigDecimal.valueOf(lastPrice),
                BigDecimal.valueOf(volume),
                BigDecimal.valueOf(lastPrice * volume),
                20L,
                BigDecimal.valueOf(priceChange),
                BigDecimal.valueOf(vwap),
                false);
    }
}
