package com.crypto.monitor.flink.ml;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.model.MlAnomalyScoreEvent;
import com.crypto.monitor.common.model.SymbolFeatureSnapshot;
import com.crypto.monitor.common.model.SymbolRegimeState;
import com.crypto.monitor.common.model.SymbolRegimeTransitionEvent;
import com.crypto.monitor.flink.sink.InfluxLineProtocolEncoder;
import java.math.BigDecimal;
import java.util.List;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.Test;

class OnnxRegimeStateMachineTest {

    private static final long COOLDOWN_MS = 120_000L;

    @Test
    void escalatesImmediatelyHoldsThroughCooldownAndRecoversToNormal() throws Exception {
        // Golden vector scores: normal_calm ~ -0.303, normal_active ~ -0.220, flash_crash ~ +0.125
        OnnxAnomalyScoringFunction fn = new OnnxAnomalyScoringFunction(
                true, "", -0.25d, 0.08d, 60_000L, COOLDOWN_MS);

        try (KeyedOneInputStreamOperatorTestHarness<String, SymbolFeatureSnapshot, MlAnomalyScoreEvent> harness =
                     ProcessFunctionTestHarnesses.forKeyedProcessFunction(
                             fn, SymbolFeatureSnapshot::getSymbol, Types.STRING)) {
            harness.open();

            // t = 60s: calm NORMAL baseline -> zero transitions emitted, stamped NORMAL
            harness.processElement(calmSnapshot("SOLUSDT", 60_000L, false), 60_000L);
            assertThat(harness.getSideOutput(OnnxAnomalyScoringFunction.ML_REGIME_TRANSITION_TAG)).isNullOrEmpty();
            assertThat(lastEnriched(harness).getMlRegime()).isEqualTo(SymbolRegimeState.NORMAL);

            // t = 120s: backfilled anomalous snapshot -> ignored by state machine
            harness.processElement(crashSnapshot("SOLUSDT", 120_000L, true), 120_000L);
            assertThat(harness.getSideOutput(OnnxAnomalyScoringFunction.ML_REGIME_TRANSITION_TAG)).isNullOrEmpty();
            assertThat(lastEnriched(harness).getMlRegime()).isEqualTo(SymbolRegimeState.NORMAL);

            // t = 180s: active window > warn (-0.25) -> escalates NORMAL -> WARN
            harness.processElement(moderateWarnSnapshot("SOLUSDT", 180_000L, false), 180_000L);
            List<SymbolRegimeTransitionEvent> transitions = transitions(harness);
            assertThat(transitions).hasSize(1);
            assertThat(transitions.get(0).getPreviousRegime()).isEqualTo(SymbolRegimeState.NORMAL);
            assertThat(transitions.get(0).getNewRegime()).isEqualTo(SymbolRegimeState.WARN);
            assertThat(lastEnriched(harness).getMlRegime()).isEqualTo(SymbolRegimeState.WARN);

            // t = 240s: flash crash -> escalates WARN -> CRITICAL immediately
            harness.processElement(crashSnapshot("SOLUSDT", 240_000L, false), 240_000L);
            transitions = transitions(harness);
            assertThat(transitions).hasSize(2);
            assertThat(transitions.get(1).getPreviousRegime()).isEqualTo(SymbolRegimeState.WARN);
            assertThat(transitions.get(1).getNewRegime()).isEqualTo(SymbolRegimeState.CRITICAL);
            assertThat(lastEnriched(harness).getMlRegime()).isEqualTo(SymbolRegimeState.CRITICAL);

            // t = 300s: clean NORMAL window -> starts cooldown (cleanNormalSince=300s), stays CRITICAL
            harness.processElement(calmSnapshot("SOLUSDT", 300_000L, false), 300_000L);
            assertThat(transitions(harness)).hasSize(2);
            assertThat(lastEnriched(harness).getMlRegime()).isEqualTo(SymbolRegimeState.CRITICAL);

            // t = 360s: moderate WARN window during cooldown -> resets cleanNormalSince, stays CRITICAL
            harness.processElement(moderateWarnSnapshot("SOLUSDT", 360_000L, false), 360_000L);
            assertThat(transitions(harness)).hasSize(2);
            assertThat(lastEnriched(harness).getMlRegime()).isEqualTo(SymbolRegimeState.CRITICAL);

            // t = 420s: clean NORMAL begins fresh cooldown (cleanNormalSince=420s)
            harness.processElement(calmSnapshot("SOLUSDT", 420_000L, false), 420_000L);
            assertThat(transitions(harness)).hasSize(2);
            assertThat(lastEnriched(harness).getMlRegime()).isEqualTo(SymbolRegimeState.CRITICAL);

            // t = 480s (60s < 120s cooldown): still held in CRITICAL
            harness.processElement(calmSnapshot("SOLUSDT", 480_000L, false), 480_000L);
            assertThat(transitions(harness)).hasSize(2);
            assertThat(lastEnriched(harness).getMlRegime()).isEqualTo(SymbolRegimeState.CRITICAL);

            // t = 540s (420s + 120s cooldown elapsed): emits RECOVERY transition -> NORMAL
            harness.processElement(calmSnapshot("SOLUSDT", 540_000L, false), 540_000L);
            transitions = transitions(harness);
            assertThat(transitions).hasSize(3);
            SymbolRegimeTransitionEvent recovery = transitions.get(2);
            assertThat(recovery.getPreviousRegime()).isEqualTo(SymbolRegimeState.CRITICAL);
            assertThat(recovery.getNewRegime()).isEqualTo(SymbolRegimeState.NORMAL);
            assertThat(SymbolRegimeTransitionEvent.isRecoveryTransition(recovery)).isTrue();
            assertThat(lastEnriched(harness).getMlRegime()).isEqualTo(SymbolRegimeState.NORMAL);

            // t = 600s: steady NORMAL emits zero additional transitions
            harness.processElement(calmSnapshot("SOLUSDT", 600_000L, false), 600_000L);
            assertThat(transitions(harness)).hasSize(3);
        }
    }

    @Test
    void influxLineProtocolEncodesRegimeTransitionPoints() {
        SymbolRegimeTransitionEvent recovery = new SymbolRegimeTransitionEvent(
                "trn-rec",
                "SOLUSDT",
                SymbolRegimeState.CRITICAL,
                SymbolRegimeState.NORMAL,
                -0.285d,
                "v1",
                "Recovered after clean cooldown",
                1_735_100_540_000L,
                new BigDecimal("0.0002"),
                new BigDecimal("18.50"));

        String line = InfluxLineProtocolEncoder.encodeMlRegimeTransition(recovery);
        assertThat(line)
                .startsWith("ml_regime_transitions,symbol=SOLUSDT,model_version=v1,previous_regime=CRITICAL,new_regime=NORMAL ")
                .contains("regime_rank=0i")
                .contains("is_recovery=true")
                .endsWith(" 1735100540000");
    }

    private static SymbolFeatureSnapshot calmSnapshot(String symbol, long eventTime, boolean backfilled) {
        SymbolFeatureSnapshot s = new SymbolFeatureSnapshot(
                symbol, eventTime,
                new BigDecimal("180.00"), new BigDecimal("0.0002"),
                new BigDecimal("0.0005"), new BigDecimal("0.0010"),
                new BigDecimal("18.30"), new BigDecimal("20.0"),
                new BigDecimal("179.982"), 1168L);
        s.setWindowStart(eventTime - 60_000L);
        s.setContainsBackfilled(backfilled);
        s.setHighLowSpread(new BigDecimal("0.0008"));
        s.setTradeCountBaselineMean(new BigDecimal("1200.0"));
        return s;
    }

    private static SymbolFeatureSnapshot moderateWarnSnapshot(String symbol, long eventTime, boolean backfilled) {
        // Matches normal_active (~ -0.220 anomalyScore), triggering WARN when warnThresholdOverride=-0.25
        SymbolFeatureSnapshot s = new SymbolFeatureSnapshot(
                symbol, eventTime,
                new BigDecimal("180.00"), new BigDecimal("-0.0009"),
                new BigDecimal("-0.0015"), new BigDecimal("0.0020"),
                new BigDecimal("26.79"), new BigDecimal("20.0"),
                new BigDecimal("180.072"), 1525L);
        s.setWindowStart(eventTime - 60_000L);
        s.setContainsBackfilled(backfilled);
        s.setHighLowSpread(new BigDecimal("0.0018"));
        s.setTradeCountBaselineMean(new BigDecimal("1200.0"));
        return s;
    }

    private static SymbolFeatureSnapshot crashSnapshot(String symbol, long eventTime, boolean backfilled) {
        SymbolFeatureSnapshot s = new SymbolFeatureSnapshot(
                symbol, eventTime,
                new BigDecimal("171.00"), new BigDecimal("-0.0480"),
                new BigDecimal("-0.0620"), new BigDecimal("-0.0750"),
                new BigDecimal("292.0"), new BigDecimal("20.0"),
                new BigDecimal("175.3846"), 12000L);
        s.setWindowStart(eventTime - 60_000L);
        s.setContainsBackfilled(backfilled);
        s.setHighLowSpread(new BigDecimal("0.0580"));
        s.setTradeCountBaselineMean(new BigDecimal("1200.0"));
        return s;
    }

    private static SymbolFeatureSnapshot lastEnriched(
            KeyedOneInputStreamOperatorTestHarness<String, SymbolFeatureSnapshot, MlAnomalyScoreEvent> harness) {
        var queue = harness.getSideOutput(OnnxAnomalyScoringFunction.ENRICHED_SNAPSHOT_TAG);
        assertThat(queue).isNotEmpty();
        return queue.stream().map(sr -> sr.getValue()).reduce((a, b) -> b).orElseThrow();
    }

    private static List<SymbolRegimeTransitionEvent> transitions(
            KeyedOneInputStreamOperatorTestHarness<String, SymbolFeatureSnapshot, MlAnomalyScoreEvent> harness) {
        var queue = harness.getSideOutput(OnnxAnomalyScoringFunction.ML_REGIME_TRANSITION_TAG);
        return queue == null ? List.of() : queue.stream().map(sr -> sr.getValue()).toList();
    }
}
