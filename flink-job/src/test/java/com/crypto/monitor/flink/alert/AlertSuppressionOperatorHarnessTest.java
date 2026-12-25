package com.crypto.monitor.flink.alert;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.model.ThresholdAlert;
import java.math.BigDecimal;
import java.util.List;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

class AlertSuppressionOperatorHarnessTest {

    @Test
    void enforcesEventTimeCooldownLateUpdatePassThroughAndSeverityEscalation() throws Exception {
        KeyedProcessOperator<String, ThresholdAlert, ThresholdAlert> operator =
                new KeyedProcessOperator<>(new AlertSuppressionProcessFunction(60_000L));

        try (KeyedOneInputStreamOperatorTestHarness<String, ThresholdAlert, ThresholdAlert> harness =
                     new KeyedOneInputStreamOperatorTestHarness<>(
                             operator,
                             alert -> alert.getSymbol() + ":" + alert.getRuleName(),
                             BasicTypeInfo.STRING_TYPE_INFO)) {
            harness.open();

            // 1. First alert at windowEnd=100_000 -> emitted with shouldNotify=true, lateUpdated=false
            harness.processElement(alert("BTCUSDT", 1, "WARN", 100_000L, "0.006"), 100_000L);

            // 2. Newer slide within cooldown (110_000 - 100_000 = 10_000 < 60_000), same severity -> suppressed
            harness.processElement(alert("BTCUSDT", 2, "WARN", 110_000L, "0.007"), 110_000L);

            // 3. Same windowEnd late re-fire (100_000) -> emitted for MySQL upsert with lateUpdated=true, shouldNotify=false
            harness.processElement(alert("BTCUSDT", 1, "WARN", 100_000L, "0.0065"), 112_000L);

            // 4. Severity escalation within cooldown (120_000, CRITICAL > WARN) -> bypasses cooldown & notifies
            harness.processElement(alert("BTCUSDT", 1, "CRITICAL", 120_000L, "0.015"), 120_000L);

            // 5. Same severity within new cooldown (170_000 - 120_000 = 50_000 < 60_000) -> suppressed
            harness.processElement(alert("BTCUSDT", 1, "WARN", 170_000L, "0.008"), 170_000L);

            // 6. After cooldown elapsed (180_000 - 120_000 = 60_000 >= 60_000) -> emitted & notifies
            harness.processElement(alert("BTCUSDT", 1, "WARN", 180_000L, "0.009"), 180_000L);

            List<ThresholdAlert> emitted = harness.extractOutputValues();
            assertThat(emitted).hasSize(4);

            assertThat(emitted.get(0).getWindowEnd()).isEqualTo(100_000L);
            assertThat(emitted.get(0).isLateUpdated()).isFalse();
            assertThat(emitted.get(0).isShouldNotify()).isTrue();

            assertThat(emitted.get(1).getWindowEnd()).isEqualTo(100_000L);
            assertThat(emitted.get(1).isLateUpdated()).isTrue();
            assertThat(emitted.get(1).isShouldNotify()).isFalse();
            assertThat(emitted.get(1).getObservedValue()).isEqualByComparingTo("0.0065");

            assertThat(emitted.get(2).getWindowEnd()).isEqualTo(120_000L);
            assertThat(emitted.get(2).getSeverity()).isEqualTo("CRITICAL");
            assertThat(emitted.get(2).isLateUpdated()).isFalse();
            assertThat(emitted.get(2).isShouldNotify()).isTrue();

            assertThat(emitted.get(3).getWindowEnd()).isEqualTo(180_000L);
            assertThat(emitted.get(3).isLateUpdated()).isFalse();
            assertThat(emitted.get(3).isShouldNotify()).isTrue();
        }
    }

    private static ThresholdAlert alert(
            String symbol, int ruleVersion, String severity, long windowEnd, String observed) {
        return new ThresholdAlert(
                symbol,
                FixedPriceMoveAlertFunction.RULE_NAME,
                ruleVersion,
                severity,
                windowEnd,
                windowEnd - 60_000L,
                windowEnd,
                new BigDecimal(observed),
                new BigDecimal("0.005"),
                false,
                windowEnd + 1_000L);
    }
}
