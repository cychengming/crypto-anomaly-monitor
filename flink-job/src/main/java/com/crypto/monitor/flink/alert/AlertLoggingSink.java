package com.crypto.monitor.flink.alert;

import com.crypto.monitor.common.model.ThresholdAlert;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stage 1 logging sink for {@link ThresholdAlert} records.
 */
public class AlertLoggingSink implements Sink<ThresholdAlert> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(AlertLoggingSink.class);

    @Override
    public SinkWriter<ThresholdAlert> createWriter(WriterInitContext context) {
        return new LoggingWriter();
    }

    private static final class LoggingWriter implements SinkWriter<ThresholdAlert> {

        @Override
        public void write(ThresholdAlert alert, Context context) {
            long detectionLagMs = alert.getDetectedAt() - alert.getWindowEnd();
            LOG.warn(
                    "[ALERT] symbol={} rule={} severity={} window=[{}, {}] observedPriceChange={} threshold={} "
                            + "detectionLagMs={} containsBackfilled={} lateUpdated={} shouldNotify={}",
                    alert.getSymbol(),
                    alert.getRuleName(),
                    alert.getSeverity(),
                    alert.getWindowStart(),
                    alert.getWindowEnd(),
                    alert.getObservedValue().toPlainString(),
                    alert.getThreshold().toPlainString(),
                    detectionLagMs,
                    alert.isContainsBackfilled(),
                    alert.isLateUpdated(),
                    alert.isShouldNotify());
        }

        @Override
        public void flush(boolean endOfInput) {
        }

        @Override
        public void close() {
        }
    }
}
