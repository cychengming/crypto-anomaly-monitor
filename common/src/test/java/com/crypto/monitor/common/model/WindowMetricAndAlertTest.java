package com.crypto.monitor.common.model;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import org.junit.jupiter.api.Test;

class WindowMetricAndAlertTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void windowMetricSupportsPojoAndJacksonRoundTrip() throws Exception {
        WindowMetric metric = new WindowMetric();
        metric.setSymbol("BTCUSDT");
        metric.setWindowSize("1m");
        metric.setWindowStart(1735100000000L);
        metric.setWindowEnd(1735100060000L);
        metric.setWindowTriggerTime(1735100062000L);
        metric.setFirstPrice(new BigDecimal("50000.00"));
        metric.setLastPrice(new BigDecimal("50250.00"));
        metric.setHigh(new BigDecimal("50300.00"));
        metric.setLow(new BigDecimal("49950.00"));
        metric.setVolume(new BigDecimal("12.3456"));
        metric.setTurnover(new BigDecimal("619000.1234"));
        metric.setTradeCount(420L);
        metric.setPriceChange(new BigDecimal("0.00500000"));
        metric.setVwap(new BigDecimal("50139.33088712"));
        metric.setContainsBackfilled(false);

        String json = objectMapper.writeValueAsString(metric);
        WindowMetric restored = objectMapper.readValue(json, WindowMetric.class);

        assertThat(restored).isEqualTo(metric);
        assertThat(restored.getPriceChange()).isEqualByComparingTo("0.005");
        assertThat(restored.getVwap()).isEqualByComparingTo("50139.33088712");
    }

    @Test
    void thresholdAlertSupportsPojoAndJacksonRoundTrip() throws Exception {
        ThresholdAlert alert = new ThresholdAlert();
        alert.setSymbol("ETHUSDT");
        alert.setRuleName("FIXED_PRICE_MOVE_1M");
        alert.setRuleVersion(1);
        alert.setSeverity("WARN");
        alert.setEventTime(1735100060000L);
        alert.setWindowStart(1735100000000L);
        alert.setWindowEnd(1735100060000L);
        alert.setObservedValue(new BigDecimal("-0.00850000"));
        alert.setThreshold(new BigDecimal("0.005"));
        alert.setContainsBackfilled(true);
        alert.setDetectedAt(1735100062100L);
        alert.setLateUpdated(true);
        alert.setShouldNotify(false);
        alert.setCooldownMs(45000L);
        alert.setWindowTriggerTime(1735100062050L);

        String json = objectMapper.writeValueAsString(alert);
        ThresholdAlert restored = objectMapper.readValue(json, ThresholdAlert.class);

        assertThat(restored).isEqualTo(alert);
        assertThat(restored.getObservedValue()).isEqualByComparingTo("-0.0085");
        assertThat(restored.isContainsBackfilled()).isTrue();
        assertThat(restored.isLateUpdated()).isTrue();
        assertThat(restored.isShouldNotify()).isFalse();
        assertThat(restored.getCooldownMs()).isEqualTo(45000L);
        assertThat(restored.getWindowTriggerTime()).isEqualTo(1735100062050L);
    }

    @Test
    void ruleDefinitionAndFeatureSnapshotSupportJacksonRoundTrip() throws Exception {
        RuleDefinition rule = new RuleDefinition(
                RuleDefinition.ruleKeyFor(RuleDefinition.WILDCARD_SYMBOL, RuleDefinition.VOLUME_SURGE_1M),
                RuleDefinition.WILDCARD_SYMBOL,
                RuleDefinition.VOLUME_SURGE_1M,
                2,
                true,
                new BigDecimal("3.5000000000"),
                60000L,
                1735100060000L);

        String ruleJson = objectMapper.writeValueAsString(rule);
        RuleDefinition restoredRule = objectMapper.readValue(ruleJson, RuleDefinition.class);
        assertThat(restoredRule).isEqualTo(rule);
        assertThat(restoredRule.getRuleKey()).isEqualTo("*:VOLUME_SURGE_1M");

        SymbolFeatureSnapshot snapshot = new SymbolFeatureSnapshot(
                "BTCUSDT",
                1735100060000L,
                new BigDecimal("50250.00"),
                new BigDecimal("0.00500000"),
                new BigDecimal("0.01200000"),
                null,
                new BigDecimal("12.3456"),
                new BigDecimal("4.10000000"),
                new BigDecimal("50139.33088712"),
                420L);

        String snapJson = objectMapper.writeValueAsString(snapshot);
        SymbolFeatureSnapshot restoredSnap = objectMapper.readValue(snapJson, SymbolFeatureSnapshot.class);
        assertThat(restoredSnap).isEqualTo(snapshot);
    }
}
