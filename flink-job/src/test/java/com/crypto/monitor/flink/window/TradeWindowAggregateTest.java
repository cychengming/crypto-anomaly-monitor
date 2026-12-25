package com.crypto.monitor.flink.window;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.model.AggTradeEvent;
import com.crypto.monitor.common.model.WindowMetric;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.state.KeyedStateStore;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.junit.jupiter.api.Test;

class TradeWindowAggregateTest {

    @Test
    void ordersFirstAndLastPriceByTradeTimeAndAggTradeIdEvenWhenOutOfOrder() {
        TradeWindowAggregateFunction agg = new TradeWindowAggregateFunction();
        TradeWindowAccumulator acc = agg.createAccumulator();

        // Out-of-order arrival: middle trade arrives first, then latest (same ts tie-break), then earliest
        acc = agg.add(trade("BTCUSDT", 200L, "102.00", "2.0", 1_000_010L, false), acc);
        acc = agg.add(trade("BTCUSDT", 302L, "105.00", "1.0", 1_000_050L, false), acc);
        acc = agg.add(trade("BTCUSDT", 301L, "104.00", "1.0", 1_000_050L, true), acc);
        acc = agg.add(trade("BTCUSDT", 101L, "101.00", "1.0", 1_000_005L, false), acc);
        acc = agg.add(trade("BTCUSDT", 100L, "100.00", "1.0", 1_000_005L, false), acc);

        assertThat(acc.getFirstPrice()).isEqualByComparingTo("100.00");
        assertThat(acc.getLastPrice()).isEqualByComparingTo("105.00");
        assertThat(acc.getHigh()).isEqualByComparingTo("105.00");
        assertThat(acc.getLow()).isEqualByComparingTo("100.00");
        assertThat(acc.getVolume()).isEqualByComparingTo("6.0");
        // turnover = 102*2 + 105*1 + 104*1 + 101*1 + 100*1 = 614.00
        assertThat(acc.getTurnover()).isEqualByComparingTo("614.00");
        assertThat(acc.getTradeCount()).isEqualTo(5L);
        assertThat(acc.isContainsBackfilled()).isTrue();

        List<WindowMetric> emitted = new ArrayList<>();
        WindowMetricProcessFunction process = new WindowMetricProcessFunction();
        process.process(
                "BTCUSDT",
                dummyContext(process, 1_000_000L, 1_060_000L),
                List.of(acc),
                new Collector<>() {
                    @Override
                    public void collect(WindowMetric record) {
                        emitted.add(record);
                    }

                    @Override
                    public void close() {
                    }
                });

        assertThat(emitted).hasSize(1);
        WindowMetric metric = emitted.get(0);
        assertThat(metric.getSymbol()).isEqualTo("BTCUSDT");
        assertThat(metric.getWindowSize()).isEqualTo("1m");
        assertThat(metric.getWindowStart()).isEqualTo(1_000_000L);
        assertThat(metric.getWindowEnd()).isEqualTo(1_060_000L);
        assertThat(metric.getPriceChange()).isEqualByComparingTo("0.05000000");
        // vwap = 614 / 6 = 102.33333333
        assertThat(metric.getVwap()).isEqualByComparingTo("102.33333333");
    }

    @Test
    void mergesAccumulatorsPreservingEventTimeOrderAndEmptyIdentity() {
        TradeWindowAggregateFunction agg = new TradeWindowAggregateFunction();
        TradeWindowAccumulator empty = agg.createAccumulator();
        TradeWindowAccumulator left = agg.add(trade("ETHUSDT", 10L, "200.00", "2.0", 2_000L, false), agg.createAccumulator());
        TradeWindowAccumulator right = agg.add(trade("ETHUSDT", 20L, "210.00", "3.0", 3_000L, true), agg.createAccumulator());

        assertThat(agg.merge(empty, left)).isEqualTo(left);
        assertThat(agg.merge(left, empty)).isEqualTo(left);

        TradeWindowAccumulator merged = agg.merge(right, left);
        assertThat(merged.getFirstPrice()).isEqualByComparingTo("200.00");
        assertThat(merged.getLastPrice()).isEqualByComparingTo("210.00");
        assertThat(merged.getHigh()).isEqualByComparingTo("210.00");
        assertThat(merged.getLow()).isEqualByComparingTo("200.00");
        assertThat(merged.getVolume()).isEqualByComparingTo("5.0");
        assertThat(merged.getTurnover()).isEqualByComparingTo("1030.00");
        assertThat(merged.getTradeCount()).isEqualTo(2L);
        assertThat(merged.isContainsBackfilled()).isTrue();
    }

    private static AggTradeEvent trade(
            String symbol, long id, String price, String qty, long tradeTime, boolean backfilled) {
        return new AggTradeEvent(
                symbol,
                id,
                new BigDecimal(price),
                new BigDecimal(qty),
                tradeTime,
                false,
                backfilled,
                tradeTime + 25L);
    }

    private static ProcessWindowFunction<TradeWindowAccumulator, WindowMetric, String, TimeWindow>.Context dummyContext(
            WindowMetricProcessFunction fn, long start, long end) {
        TimeWindow window = new TimeWindow(start, end);
        return fn.new Context() {
            @Override
            public TimeWindow window() {
                return window;
            }

            @Override
            public long currentProcessingTime() {
                return end;
            }

            @Override
            public long currentWatermark() {
                return end;
            }

            @Override
            public KeyedStateStore windowState() {
                return null;
            }

            @Override
            public KeyedStateStore globalState() {
                return null;
            }

            @Override
            public <X> void output(OutputTag<X> outputTag, X value) {
            }
        };
    }
}
