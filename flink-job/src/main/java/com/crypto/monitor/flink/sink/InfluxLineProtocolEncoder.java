package com.crypto.monitor.flink.sink;

import com.crypto.monitor.common.model.PipelineHealthEvent;
import com.crypto.monitor.common.model.WindowMetric;
import com.crypto.monitor.common.risk.PortfolioRiskSnapshot;
import java.math.BigDecimal;

/**
 * Encodes {@link WindowMetric} and {@link PipelineHealthEvent} instances into InfluxDB 2.x Line Protocol (ms precision).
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

    public static String encodeHealth(PipelineHealthEvent event) {
        StringBuilder sb = new StringBuilder(160);
        sb.append("pipeline_health");
        sb.append(",symbol=").append(escapeTagValue(event.getSymbol()));
        sb.append(",event_type=").append(escapeTagValue(event.getEventType()));
        sb.append(",source=").append(escapeTagValue(event.getSource()));
        sb.append(' ');

        boolean wroteField = false;
        wroteField = appendIntField(sb, "gap_from_id", event.getGapFromId(), wroteField);
        wroteField = appendIntField(sb, "gap_to_id", event.getGapToId(), wroteField);
        wroteField = appendIntField(sb, "late_count", event.getLateCount(), wroteField);
        wroteField = appendIntField(sb, "reconnect_count", event.getReconnectCount(), wroteField);
        wroteField = appendIntField(sb, "stale_ms", event.getStaleMs(), wroteField);
        if (!wroteField) {
            sb.append("late_count=0i");
        }
        sb.append(' ').append(event.getEventTime());
        return sb.toString();
    }

    public static String encodePortfolioRisk(PortfolioRiskSnapshot snap) {
        StringBuilder sb = new StringBuilder(256);
        sb.append("portfolio_risk");
        sb.append(",account_id=").append(escapeTagValue(snap.getAccountId()));
        sb.append(",control_state=").append(escapeTagValue(snap.getControlState()));
        sb.append(' ');
        appendDecimalField(sb, "cash_balance", snap.getCashBalance()).append(',');
        appendDecimalField(sb, "equity", snap.getEquity()).append(',');
        appendDecimalField(sb, "peak_equity", snap.getPeakEquity()).append(',');
        appendDecimalField(sb, "realized_pnl", snap.getRealizedPnl()).append(',');
        appendDecimalField(sb, "unrealized_pnl", snap.getUnrealizedPnl()).append(',');
        appendDecimalField(sb, "gross_exposure", snap.getGrossExposure()).append(',');
        appendDecimalField(sb, "net_exposure", snap.getNetExposure()).append(',');
        appendDecimalField(sb, "maintenance_margin", snap.getMaintenanceMargin()).append(',');
        appendDecimalField(sb, "margin_utilization", snap.getMarginUtilization()).append(',');
        appendDecimalField(sb, "drawdown_pct", snap.getDrawdownPct());
        sb.append(' ').append(snap.getEventTime());
        return sb.toString();
    }

    private static boolean appendIntField(StringBuilder sb, String name, Long value, boolean hasPrevious) {
        if (value == null) {
            return hasPrevious;
        }
        if (hasPrevious) {
            sb.append(',');
        }
        sb.append(name).append('=').append(value).append('i');
        return true;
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
