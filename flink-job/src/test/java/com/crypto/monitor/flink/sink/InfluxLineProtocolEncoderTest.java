package com.crypto.monitor.flink.sink;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.model.WindowMetric;
import java.math.BigDecimal;
import org.junit.jupiter.api.Test;

class InfluxLineProtocolEncoderTest {

    @Test
    void encodesWindowMetricIntoInfluxLineProtocolWithMillisecondTimestamp() {
        WindowMetric metric = new WindowMetric(
                "BTCUSDT",
                "1m",
                1735100000000L,
                1735100060000L,
                1735100062000L,
                new BigDecimal("50000.00"),
                new BigDecimal("50100.00"),
                new BigDecimal("50150.00"),
                new BigDecimal("49980.00"),
                new BigDecimal("12.5000"),
                new BigDecimal("625625.00"),
                120L,
                new BigDecimal("0.00200000"),
                new BigDecimal("50050.00000000"),
                true);

        String line = InfluxLineProtocolEncoder.encode(metric);

        assertThat(line).isEqualTo(
                "window_metrics,symbol=BTCUSDT,window_size=1m "
                        + "first_price=50000.00,"
                        + "last_price=50100.00,"
                        + "high=50150.00,"
                        + "low=49980.00,"
                        + "volume=12.5000,"
                        + "turnover=625625.00,"
                        + "trade_count=120i,"
                        + "price_change=0.00200000,"
                        + "vwap=50050.00000000,"
                        + "contains_backfilled=true "
                        + "1735100060000");
    }
}
