package com.crypto.monitor.flink.sink;

import com.crypto.monitor.common.model.WindowMetric;
import java.math.BigDecimal;

/**
 * Encodes {@link WindowMetric} instances into InfluxDB 2.x Line Protocol (millisecond precision).
 */
public final class InfluxLineProtocolEncoder {

    private InfluxLineProtocolEncoder() {
    }

    public static String encode(WindowMetric metric) {
        StringBuilder sb = new StringBuilder(256);
        sb.append("window_metrics");
        sb.append(",symbol=").append(escapeTagValue(metric.getSymbol()));
        sb.append(",window_size=").append(escapeTagValue(metric.getWindowSize()));
        sb.append(' ');
        appendDecimalField(sb, "first_price", metric.getFirstPrice()).append(',');
        appendDecimalField(sb, "last_price", metric.getLastPrice()).append(',');
        appendDecimalField(sb, "high", metric.getHigh()).append(',');
        appendDecimalField(sb, "low", metric.getLow()).append(',');
        appendDecimalField(sb, "volume", metric.getVolume()).append(',');
        appendDecimalField(sb, "turnover", metric.getTurnover()).append(',');
        sb.append("trade_count=").append(metric.getTradeCount()).append("i,");
        appendDecimalField(sb, "price_change", metric.getPriceChange()).append(',');
        appendDecimalField(sb, "vwap", metric.getVwap()).append(',');
        sb.append("contains_backfilled=").append(metric.isContainsBackfilled());
        sb.append(' ').append(metric.getWindowEnd());
        return sb.toString();
    }

    private static StringBuilder appendDecimalField(StringBuilder sb, String name, BigDecimal value) {
        BigDecimal safe = value != null ? value : BigDecimal.ZERO;
        return sb.append(name).append('=').append(safe.toPlainString());
    }

    private static String escapeTagValue(String value) {
        if (value == null || value.isEmpty()) {
            return "unknown";
        }
        return value
                .replace("\\", "\\\\")
                .replace(",", "\\,")
                .replace("=", "\\=")
                .replace(" ", "\\ ");
    }
}
