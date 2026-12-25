package com.crypto.monitor.flink.alert;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.model.ThresholdAlert;
import com.crypto.monitor.common.model.WindowMetric;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;

class FixedPriceMoveAlertFunctionTest {

    @Test
    void emitsAlertOnlyWhenAbsolutePriceChangeExceedsThreshold() {
        FixedPriceMoveAlertFunction fn = new FixedPriceMoveAlertFunction(new BigDecimal("0.005"));
        List<ThresholdAlert> alerts = new ArrayList<>();
        Collector<ThresholdAlert> collector = new Collector<>() {
            @Override
            public void collect(ThresholdAlert record) {
                alerts.add(record);
            }

            @Override
            public void close() {
            }
        };

        fn.flatMap(metric("BTCUSDT", "0.00500000"), collector);
        assertThat(alerts).isEmpty();

        fn.flatMap(metric("BTCUSDT", "0.00500001"), collector);
        fn.flatMap(metric("ETHUSDT", "-0.00750000"), collector);

        assertThat(alerts).hasSize(2);
        assertThat(alerts.get(0).getSymbol()).isEqualTo("BTCUSDT");
        assertThat(alerts.get(0).getRuleName()).isEqualTo(FixedPriceMoveAlertFunction.RULE_NAME);
        assertThat(alerts.get(0).getSeverity()).isEqualTo("WARN");
        assertThat(alerts.get(1).getSymbol()).isEqualTo("ETHUSDT");
        assertThat(alerts.get(1).getObservedValue()).isEqualByComparingTo("-0.00750000");
    }

    private static WindowMetric metric(String symbol, String priceChange) {
        return new WindowMetric(
                symbol,
                "1m",
                1_000_000L,
                1_060_000L,
                1_062_000L,
                new BigDecimal("100.00"),
                new BigDecimal("101.00"),
                new BigDecimal("101.00"),
                new BigDecimal("100.00"),
                new BigDecimal("10.0"),
                new BigDecimal("1005.0"),
                5L,
                new BigDecimal(priceChange),
                new BigDecimal("100.5"),
                false);
    }
}
