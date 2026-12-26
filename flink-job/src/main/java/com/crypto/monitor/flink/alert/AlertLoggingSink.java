package com.crypto.monitor.flink.alert;

import com.crypto.monitor.common.metrics.LatencyStats;
import com.crypto.monitor.common.model.ThresholdAlert;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Logging sink for {@link ThresholdAlert} records that measures detection lag and
 * post-trigger pipeline processing latency percentiles ({@code p50}/{@code p99}).
 */
public class AlertLoggingSink implements Sink<ThresholdAlert> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(AlertLoggingSink.class);

    @Override
    public SinkWriter<ThresholdAlert> createWriter(WriterInitContext context) {
        return new LoggingWriter();
    }

    private static final class LoggingWriter implements SinkWriter<ThresholdAlert> {

        private static final long SUMMARY_INTERVAL_MS = 10_000L;

        private final LatencyStats detectionLagStats = new LatencyStats();
        private final LatencyStats processingLatencyStats = new LatencyStats();
        private long lastSummaryMs = System.currentTimeMillis();

        @Override
        public void write(ThresholdAlert alert, Context context) {
            long writeTime = System.currentTimeMillis();
            long detectionLagMs = writeTime - alert.getWindowEnd();
            detectionLagStats.record(detectionLagMs);

            long processingLatencyMs = -1L;
            if (alert.getWindowTriggerTime() > 0L) {
                processingLatencyMs = Math.max(0L, writeTime - alert.getWindowTriggerTime());
                processingLatencyStats.record(processingLatencyMs);
            }

            LOG.warn(
                    "[ALERT] symbol={} rule={} v{} severity={} window=[{}, {}] observed={} threshold={} "
                            + "detectionLagMs={} processingLatencyMs={} containsBackfilled={} lateUpdated={} shouldNotify={}",
                    alert.getSymbol(),
                    alert.getRuleName(),
                    alert.getRuleVersion(),
                    alert.getSeverity(),
                    alert.getWindowStart(),
                    alert.getWindowEnd(),
                    alert.getObservedValue().toPlainString(),
                    alert.getThreshold().toPlainString(),
                    detectionLagMs,
                    processingLatencyMs,
                    alert.isContainsBackfilled(),
                    alert.isLateUpdated(),
                    alert.isShouldNotify());

            long count = detectionLagStats.snapshot().totalCount();
            if (count % 5 == 0 || (writeTime - lastSummaryMs) >= SUMMARY_INTERVAL_MS) {
                logSummary(false);
                lastSummaryMs = writeTime;
            }
        }

        @Override
        public void flush(boolean endOfInput) {
        }

        @Override
        public void close() {
            if (detectionLagStats.snapshot().totalCount() > 0) {
                logSummary(true);
            }
        }

        private void logSummary(boolean closing) {
            LOG.info(
                    "[ALERT_LATENCY{}] detectionLagMs=[{}] processingLatencyMs=[{}]",
                    closing ? "_FINAL" : "",
                    detectionLagStats.snapshot().formatCompact(),
                    processingLatencyStats.snapshot().formatCompact());
        }
    }
}
