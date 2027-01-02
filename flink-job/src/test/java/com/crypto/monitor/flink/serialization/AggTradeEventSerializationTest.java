package com.crypto.monitor.flink.serialization;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.model.AggTradeEvent;
import com.crypto.monitor.common.model.MlAnomalyScoreEvent;
import com.crypto.monitor.common.model.PipelineHealthEvent;
import com.crypto.monitor.common.model.RuleDefinition;
import com.crypto.monitor.common.model.SymbolFeatureSnapshot;
import com.crypto.monitor.common.model.SymbolRegimeState;
import com.crypto.monitor.common.model.SymbolRegimeTransitionEvent;
import com.crypto.monitor.common.model.ThresholdAlert;
import com.crypto.monitor.common.model.WindowMetric;
import com.crypto.monitor.common.risk.AccountRiskLimits;
import com.crypto.monitor.common.risk.MarkPriceTick;
import com.crypto.monitor.common.risk.PortfolioRiskEvent;
import com.crypto.monitor.common.risk.PortfolioRiskSnapshot;
import com.crypto.monitor.common.risk.RiskAuditEvent;
import com.crypto.monitor.common.risk.RiskCommandEvent;
import com.crypto.monitor.common.risk.RiskControlState;
import com.crypto.monitor.common.risk.SimulatedFillEvent;
import com.crypto.monitor.common.risk.SimulatedOrderEvent;
import com.crypto.monitor.flink.alert.AlertSuppressionState;
import com.crypto.monitor.flink.risk.AccountPortfolioState;
import com.crypto.monitor.flink.risk.AccountPositionEntry;
import com.crypto.monitor.flink.risk.PortfolioInputEvent;
import com.crypto.monitor.flink.rules.MinuteSummary;
import com.crypto.monitor.flink.window.TradeWindowAccumulator;
import java.math.BigDecimal;
import org.apache.flink.api.common.serialization.SerializerConfigImpl;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.java.typeutils.GenericTypeInfo;
import org.apache.flink.api.java.typeutils.PojoTypeInfo;
import org.apache.flink.api.java.typeutils.TypeExtractor;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.junit.jupiter.api.Test;

class AggTradeEventSerializationTest {

    @Test
    void allPipelinePojosSerializeWithoutKryoFallback() throws Exception {
        AggTradeEvent event = new AggTradeEvent(
                "BTCUSDT",
                26129L,
                new BigDecimal("96543.2100"),
                new BigDecimal("0.01250000"),
                1735100000123L,
                true,
                false,
                1735100000145L);
        assertPojoRoundTrip(AggTradeEvent.class, event);

        TradeWindowAccumulator acc = new TradeWindowAccumulator();
        acc.setMinTradeTime(1735100000100L);
        acc.setMinAggTradeId(100L);
        acc.setFirstPrice(new BigDecimal("96500.00"));
        acc.setMaxTradeTime(1735100059900L);
        acc.setMaxAggTradeId(250L);
        acc.setLastPrice(new BigDecimal("96600.00"));
        acc.setHigh(new BigDecimal("96650.00"));
        acc.setLow(new BigDecimal("96480.00"));
        acc.setVolume(new BigDecimal("4.5000"));
        acc.setTurnover(new BigDecimal("434475.00"));
        acc.setTradeCount(151L);
        acc.setContainsBackfilled(true);
        assertPojoRoundTrip(TradeWindowAccumulator.class, acc);

        WindowMetric metric = new WindowMetric(
                "BTCUSDT",
                "1m",
                1735100000000L,
                1735100060000L,
                1735100062000L,
                new BigDecimal("96500.00"),
                new BigDecimal("96600.00"),
                new BigDecimal("96650.00"),
                new BigDecimal("96480.00"),
                new BigDecimal("4.5000"),
                new BigDecimal("434475.00"),
                151L,
                new BigDecimal("0.00103627"),
                new BigDecimal("96550.00000000"),
                false);
        assertPojoRoundTrip(WindowMetric.class, metric);

        ThresholdAlert alert = new ThresholdAlert(
                "ETHUSDT",
                "FIXED_PRICE_MOVE_1M",
                1,
                "WARN",
                1735100060000L,
                1735100000000L,
                1735100060000L,
                new BigDecimal("0.00650000"),
                new BigDecimal("0.005"),
                false,
                1735100062100L,
                true,
                false,
                60_000L,
                1735100062050L);
        assertPojoRoundTrip(ThresholdAlert.class, alert);

        AlertSuppressionState suppressionState = new AlertSuppressionState(1735100060000L, "WARN", 3L);
        assertPojoRoundTrip(AlertSuppressionState.class, suppressionState);

        PipelineHealthEvent lateHealth = PipelineHealthEvent.lateEvent(
                "BTCUSDT",
                "flink-job",
                1735100060000L,
                1L,
                12500L);
        assertPojoRoundTrip(PipelineHealthEvent.class, lateHealth);

        PipelineHealthEvent gapHealth = new PipelineHealthEvent(
                "ETHUSDT",
                "GAP",
                "collector",
                1735100070000L,
                1000L,
                1050L,
                null,
                1L,
                null);
        assertPojoRoundTrip(PipelineHealthEvent.class, gapHealth);

        RuleDefinition ruleDef = new RuleDefinition(
                "*:VOLUME_SURGE_1M",
                "*",
                RuleDefinition.VOLUME_SURGE_1M,
                2,
                true,
                new BigDecimal("3.0"),
                60_000L,
                1735100060000L);
        assertPojoRoundTrip(RuleDefinition.class, ruleDef);

        SymbolFeatureSnapshot populatedSnapshot = new SymbolFeatureSnapshot(
                "BTCUSDT",
                1735100060000L,
                new BigDecimal("96600.00"),
                new BigDecimal("0.00103627"),
                new BigDecimal("0.00450000"),
                new BigDecimal("-0.00210000"),
                new BigDecimal("4.5000"),
                new BigDecimal("2.10000000"),
                new BigDecimal("96550.00000000"),
                151L);
        populatedSnapshot.setWindowStart(1735100000000L);
        populatedSnapshot.setContainsBackfilled(true);
        populatedSnapshot.setHighLowSpread(new BigDecimal("0.00176166"));
        populatedSnapshot.setTradeCountBaselineMean(new BigDecimal("120.00000000"));
        populatedSnapshot.setMlAnomalyScore(new BigDecimal("0.012345"));
        populatedSnapshot.setMlModelVersion("v1");
        populatedSnapshot.setMlRegime(SymbolRegimeState.WARN);
        populatedSnapshot.setMlRegimeReason("ONNX score 0.0123 >= warn threshold");
        populatedSnapshot.setMlRegimeUpdatedAt(1735100060000L);
        assertPojoRoundTrip(SymbolFeatureSnapshot.class, populatedSnapshot);

        SymbolRegimeState regimeState = new SymbolRegimeState(
                "BTCUSDT",
                SymbolRegimeState.CRITICAL,
                1735100060000L,
                1735100060000L,
                0L,
                0.1425d,
                "ONNX score 0.1425 >= critical threshold 0.0842",
                "v1");
        assertPojoRoundTrip(SymbolRegimeState.class, regimeState);

        SymbolRegimeTransitionEvent transitionEvent = new SymbolRegimeTransitionEvent(
                "trn-1",
                "BTCUSDT",
                SymbolRegimeState.WARN,
                SymbolRegimeState.CRITICAL,
                0.1425d,
                "v1",
                "ONNX score 0.1425 >= critical threshold 0.0842",
                1735100060000L,
                new BigDecimal("-0.04800000"),
                new BigDecimal("300.0000"));
        assertPojoRoundTrip(SymbolRegimeTransitionEvent.class, transitionEvent);

        MlAnomalyScoreEvent mlScore = new MlAnomalyScoreEvent(
                "BTCUSDT",
                1735100060000L,
                1735100000000L,
                1735100060000L,
                "market-anomaly-iforest",
                "v1",
                new BigDecimal("0.142500"),
                new BigDecimal("-0.142500"),
                true,
                "CRITICAL",
                215L,
                new BigDecimal("-0.04800000"),
                new BigDecimal("0.05800000"),
                new BigDecimal("14.5000"),
                new BigDecimal("10.0000"));
        assertPojoRoundTrip(MlAnomalyScoreEvent.class, mlScore);

        SymbolFeatureSnapshot nullableSnapshot = new SymbolFeatureSnapshot(
                "ETHUSDT",
                1735100060000L,
                new BigDecimal("3200.00"),
                new BigDecimal("0.00100000"),
                null,
                null,
                new BigDecimal("10.0000"),
                null,
                new BigDecimal("3199.50000000"),
                45L);
        assertPojoRoundTrip(SymbolFeatureSnapshot.class, nullableSnapshot);

        MinuteSummary minuteSummary = new MinuteSummary(
                1735100060000L,
                new BigDecimal("96600.00"),
                new BigDecimal("4.5000"),
                new BigDecimal("96550.00000000"),
                151L);
        assertPojoRoundTrip(MinuteSummary.class, minuteSummary);

        // Stage 6 Simulated Risk POJOs
        assertPojoRoundTrip(AccountRiskLimits.class, AccountRiskLimits.defaultFor("acct-steady"));
        assertPojoRoundTrip(SimulatedOrderEvent.class, new SimulatedOrderEvent(
                "ord-1", "acct-steady", "BTCUSDT", "BUY", "MARKET",
                new BigDecimal("0.25"), null, new BigDecimal("50000"),
                "PENDING", null, false, 1735100000000L));
        SimulatedFillEvent fillEvent = new SimulatedFillEvent(
                "exec-1", "ord-1", "acct-steady", "BTCUSDT", "BUY",
                new BigDecimal("0.25"), new BigDecimal("50000"), BigDecimal.ZERO, 1735100001000L);
        assertPojoRoundTrip(SimulatedFillEvent.class, fillEvent);
        assertPojoRoundTrip(MarkPriceTick.class, new MarkPriceTick("BTCUSDT", new BigDecimal("50100"), 1735100002000L));
        RiskCommandEvent cmdEvent = new RiskCommandEvent(
                "cmd-1", "acct-steady", RiskCommandEvent.CMD_CANCEL_ALL, RiskControlState.HALTED,
                "Drawdown", "flink", 1735100003000L);
        assertPojoRoundTrip(RiskCommandEvent.class, cmdEvent);
        AccountPositionEntry posEntry = new AccountPositionEntry(
                "BTCUSDT", new BigDecimal("0.25"), new BigDecimal("50000"));
        assertPojoRoundTrip(AccountPositionEntry.class, posEntry);
        assertPojoRoundTrip(AccountPortfolioState.class, new AccountPortfolioState(
                "acct-steady", new BigDecimal("87500"), BigDecimal.ZERO, new BigDecimal("100000"),
                RiskControlState.ACTIVE, false, new AccountPositionEntry[]{posEntry}));
        assertPojoRoundTrip(PortfolioInputEvent.class, PortfolioInputEvent.fromFill(fillEvent));
        assertPojoRoundTrip(PortfolioInputEvent.class, PortfolioInputEvent.fromCommand(cmdEvent));
        assertPojoRoundTrip(PortfolioRiskSnapshot.class, new PortfolioRiskSnapshot(
                "acct-steady", 1735100002000L, new BigDecimal("87500"), new BigDecimal("100025"),
                new BigDecimal("100025"), BigDecimal.ZERO, new BigDecimal("25"),
                new BigDecimal("12525"), new BigDecimal("12525"), new BigDecimal("1252.5"),
                new BigDecimal("0.0125"), BigDecimal.ZERO, RiskControlState.ACTIVE, "BTCUSDT:0.25"));
        assertPojoRoundTrip(PortfolioRiskEvent.class, new PortfolioRiskEvent(
                "acct-steady", "RISK_WARN", RiskControlState.ACTIVE,
                new BigDecimal("0.025"), new BigDecimal("0.5"), new BigDecimal("97500"),
                "Approaching drawdown", 1735100004000L));
        assertPojoRoundTrip(RiskAuditEvent.class, new RiskAuditEvent(
                "aud-1", "ORDER", "acct-steady", "ord-1", "BTCUSDT", "BUY",
                new BigDecimal("0.25"), new BigDecimal("50000"), "APPROVED", "OK",
                "gateway", 1735100005000L));
    }

    private static <T> void assertPojoRoundTrip(Class<T> clazz, T original) throws Exception {
        TypeInformation<T> typeInfo = TypeExtractor.getForClass(clazz);
        assertThat(typeInfo).isInstanceOf(PojoTypeInfo.class);
        assertThat(typeInfo).isNotInstanceOf(GenericTypeInfo.class);

        SerializerConfigImpl serializerConfig = new SerializerConfigImpl();
        serializerConfig.setGenericTypes(false);

        TypeSerializer<T> serializer = typeInfo.createSerializer(serializerConfig);

        DataOutputSerializer out = new DataOutputSerializer(512);
        serializer.serialize(original, out);

        DataInputDeserializer in = new DataInputDeserializer(out.getCopyOfBuffer());
        T restored = serializer.deserialize(in);

        assertThat(restored).isEqualTo(original);
    }
}
