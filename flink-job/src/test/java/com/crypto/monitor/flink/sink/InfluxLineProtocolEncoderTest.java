package com.crypto.monitor.flink.sink;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.model.PipelineHealthEvent;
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

    @Test
    void encodesPipelineHealthEventOmittingNullOptionalFields() {
        PipelineHealthEvent lateEvent = PipelineHealthEvent.lateEvent(
                "BTCUSDT",
                "flink-job",
                1735100010000L,
                1L,
                14200L);

        assertThat(InfluxLineProtocolEncoder.encodeHealth(lateEvent)).isEqualTo(
                "pipeline_health,symbol=BTCUSDT,event_type=LATE_EVENT,source=flink-job "
                        + "late_count=1i,stale_ms=14200i 1735100010000");

        PipelineHealthEvent gapEvent = new PipelineHealthEvent(
                "ETHUSDT",
                "GAP",
                "collector",
                1735100020000L,
                500L,
                525L,
                null,
                1L,
                null);

        assertThat(InfluxLineProtocolEncoder.encodeHealth(gapEvent)).isEqualTo(
                "pipeline_health,symbol=ETHUSDT,event_type=GAP,source=collector "
                        + "gap_from_id=500i,gap_to_id=525i,reconnect_count=1i 1735100020000");
    }
}
