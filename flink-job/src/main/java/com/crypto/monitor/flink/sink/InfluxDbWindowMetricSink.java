package com.crypto.monitor.flink.sink;

import com.crypto.monitor.common.model.WindowMetric;
import java.net.URI;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;

/**
 * Batched, retry-capable Flink {@link Sink} writing {@link WindowMetric} points to InfluxDB 2.x.
 */
public class InfluxDbWindowMetricSink implements Sink<WindowMetric> {

    private static final long serialVersionUID = 1L;

    private final String influxUrl;
    private final String org;
    private final String bucket;
    private final String token;
    private final int batchSize;
    private final long flushIntervalMs;

    public InfluxDbWindowMetricSink(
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
    public SinkWriter<WindowMetric> createWriter(WriterInitContext context) {
        return new InfluxLineBatchWriter<>(
                influxUrl,
                org,
                bucket,
                token,
                batchSize,
                flushIntervalMs,
                InfluxLineProtocolEncoder::encode,
                null);
    }

    static URI buildWriteUri(String influxUrl, String org, String bucket) {
        return InfluxLineBatchWriter.buildWriteUri(influxUrl, org, bucket);
    }
}
