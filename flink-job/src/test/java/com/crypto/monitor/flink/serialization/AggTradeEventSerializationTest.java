package com.crypto.monitor.flink.serialization;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.model.AggTradeEvent;
import com.crypto.monitor.common.model.PipelineHealthEvent;
import com.crypto.monitor.common.model.RuleDefinition;
import com.crypto.monitor.common.model.SymbolFeatureSnapshot;
import com.crypto.monitor.common.model.ThresholdAlert;
import com.crypto.monitor.common.model.WindowMetric;
import com.crypto.monitor.flink.alert.AlertSuppressionState;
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
        assertPojoRoundTrip(SymbolFeatureSnapshot.class, populatedSnapshot);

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
