package com.crypto.monitor.flink.window;

import com.crypto.monitor.common.model.WindowMetric;
import java.math.BigDecimal;
import java.math.RoundingMode;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/**
 * Converts a {@link TradeWindowAccumulator} into a {@link WindowMetric} enriched with window bounds and VWAP.
 */
public class WindowMetricProcessFunction
        extends ProcessWindowFunction<TradeWindowAccumulator, WindowMetric, String, TimeWindow> {

    private static final long serialVersionUID = 1L;
    private static final int RATIO_SCALE = 8;

    @Override
    public void process(
            String symbol,
            Context context,
            Iterable<TradeWindowAccumulator> elements,
            Collector<WindowMetric> out) {
        TradeWindowAccumulator acc = elements.iterator().next();
        if (acc == null || acc.getTradeCount() == 0) {
            return;
        }

        BigDecimal firstPrice = acc.getFirstPrice();
        BigDecimal lastPrice = acc.getLastPrice();
        BigDecimal volume = acc.getVolume();
        BigDecimal turnover = acc.getTurnover();

        BigDecimal priceChange = BigDecimal.ZERO;
        if (firstPrice != null && firstPrice.signum() > 0 && lastPrice != null) {
            priceChange = lastPrice.subtract(firstPrice).divide(firstPrice, RATIO_SCALE, RoundingMode.HALF_UP);
        }

        BigDecimal vwap = BigDecimal.ZERO;
        if (volume != null && volume.signum() > 0 && turnover != null) {
            vwap = turnover.divide(volume, RATIO_SCALE, RoundingMode.HALF_UP);
        }

        TimeWindow window = context.window();
        out.collect(new WindowMetric(
                symbol,
                "1m",
                window.getStart(),
                window.getEnd(),
                System.currentTimeMillis(),
                firstPrice,
                lastPrice,
                acc.getHigh(),
                acc.getLow(),
                volume,
                turnover,
                acc.getTradeCount(),
                priceChange,
                vwap,
                acc.isContainsBackfilled()));
    }
}
