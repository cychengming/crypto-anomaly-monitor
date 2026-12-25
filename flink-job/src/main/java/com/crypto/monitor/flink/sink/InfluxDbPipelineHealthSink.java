package com.crypto.monitor.flink.sink;

import com.crypto.monitor.common.model.PipelineHealthEvent;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Batched, retry-capable Flink {@link Sink} writing {@link PipelineHealthEvent} points to InfluxDB 2.x.
 */
public class InfluxDbPipelineHealthSink implements Sink<PipelineHealthEvent> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(InfluxDbPipelineHealthSink.class);

    private final String influxUrl;
    private final String org;
    private final String bucket;
    private final String token;
    private final int batchSize;
    private final long flushIntervalMs;

    public InfluxDbPipelineHealthSink(
            String influxUrl,
            String org,
            String bucket,
            String token,
            int batchSize,
            long flushIntervalMs) {
        this.influxUrl = InfluxLineBatchWriter.stripTrailingSlash(
                InfluxLineBatchWriter.requireNonBlank(influxUrl, "influxUrl"));
        this.org = InfluxLineBatchWriter.requireNonBlank(org, "org");
        this.bucket = InfluxLineBatchWriter.requireNonBlank(bucket, "bucket");
        this.token = InfluxLineBatchWriter.requireNonBlank(token, "token");
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive");
        }
        if (flushIntervalMs < 0) {
            throw new IllegalArgumentException("flushIntervalMs must be non-negative");
        }
        this.batchSize = batchSize;
        this.flushIntervalMs = flushIntervalMs;
    }

    @Override
    public SinkWriter<PipelineHealthEvent> createWriter(WriterInitContext context) {
        return new InfluxLineBatchWriter<>(
                influxUrl,
                org,
                bucket,
                token,
                batchSize,
                flushIntervalMs,
                InfluxLineProtocolEncoder::encodeHealth,
                event -> LOG.warn(
                        "[PIPELINE_HEALTH] symbol={} eventType={} source={} eventTime={} lateCount={} staleMs={}",
                        event.getSymbol(),
                        event.getEventType(),
                        event.getSource(),
                        event.getEventTime(),
                        event.getLateCount(),
                        event.getStaleMs()));
    }
}
