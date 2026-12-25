package com.crypto.monitor.flink.alert;

import com.crypto.monitor.common.model.ThresholdAlert;
import com.crypto.monitor.common.model.WindowMetric;
import java.math.BigDecimal;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;

/**
 * Evaluates a fixed 1-minute intra-window price change limit: {@code |priceChange| > threshold}.
 */
public class FixedPriceMoveAlertFunction implements FlatMapFunction<WindowMetric, ThresholdAlert> {

    private static final long serialVersionUID = 1L;
    public static final String RULE_NAME = "FIXED_PRICE_MOVE_1M";

    private final BigDecimal threshold;

    public FixedPriceMoveAlertFunction(BigDecimal threshold) {
        if (threshold == null || threshold.signum() < 0) {
            throw new IllegalArgumentException("threshold must be non-negative");
        }
        this.threshold = threshold;
    }

    @Override
    public void flatMap(WindowMetric metric, Collector<ThresholdAlert> out) {
        if (metric == null || metric.getPriceChange() == null) {
            return;
        }
        if (metric.getPriceChange().abs().compareTo(threshold) > 0) {
            out.collect(new ThresholdAlert(
                    metric.getSymbol(),
                    RULE_NAME,
                    1,
                    "WARN",
                    metric.getWindowEnd(),
                    metric.getWindowStart(),
                    metric.getWindowEnd(),
                    metric.getPriceChange(),
                    threshold,
                    metric.isContainsBackfilled(),
                    System.currentTimeMillis()));
        }
    }
}
