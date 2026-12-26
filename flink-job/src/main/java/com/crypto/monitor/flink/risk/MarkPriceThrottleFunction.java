package com.crypto.monitor.flink.risk;

import com.crypto.monitor.common.model.AggTradeEvent;
import com.crypto.monitor.common.risk.MarkPriceTick;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Throttles raw {@link AggTradeEvent} ticks per symbol down to bounded {@link MarkPriceTick}
 * broadcast updates so {@code PortfolioRiskJob} re-marks accounts without broadcast saturation.
 */
public class MarkPriceThrottleFunction extends KeyedProcessFunction<String, AggTradeEvent, MarkPriceTick> {

    private static final long serialVersionUID = 1L;

    private final long minEmitIntervalMs;
    private transient ValueState<Long> lastEmitWallMs;

    public MarkPriceThrottleFunction(long minEmitIntervalMs) {
        if (minEmitIntervalMs < 0) {
            throw new IllegalArgumentException("minEmitIntervalMs must be non-negative");
        }
        this.minEmitIntervalMs = minEmitIntervalMs;
    }

    @Override
    public void open(OpenContext openContext) {
        this.lastEmitWallMs = getRuntimeContext().getState(
                new ValueStateDescriptor<>("mark-price-last-emit-ms", Long.class));
    }

    @Override
    public void processElement(AggTradeEvent trade, Context ctx, Collector<MarkPriceTick> out) throws Exception {
        if (trade == null || trade.getSymbol() == null || trade.getPrice() == null) {
            return;
        }
        if (minEmitIntervalMs == 0L) {
            out.collect(new MarkPriceTick(trade.getSymbol(), trade.getPrice(), trade.getTradeTime()));
            return;
        }
        long now = System.currentTimeMillis();
        Long last = lastEmitWallMs.value();
        if (last == null || (now - last) >= minEmitIntervalMs) {
            lastEmitWallMs.update(now);
            out.collect(new MarkPriceTick(trade.getSymbol(), trade.getPrice(), trade.getTradeTime()));
        }
    }
}
