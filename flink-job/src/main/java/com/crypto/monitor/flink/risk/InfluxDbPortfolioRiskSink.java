package com.crypto.monitor.flink.risk;

import com.crypto.monitor.common.risk.PortfolioRiskSnapshot;
import com.crypto.monitor.flink.sink.InfluxLineBatchWriter;
import com.crypto.monitor.flink.sink.InfluxLineProtocolEncoder;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;

/**
 * Batched Flink {@link Sink} writing {@link PortfolioRiskSnapshot} points to InfluxDB bucket {@code portfolio_risk}.
 */
public class InfluxDbPortfolioRiskSink implements Sink<PortfolioRiskSnapshot> {

    private static final long serialVersionUID = 1L;

    private final String influxUrl;
    private final String org;
    private final String bucket;
    private final String token;
    private final int batchSize;
    private final long flushIntervalMs;

    public InfluxDbPortfolioRiskSink(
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
    public SinkWriter<PortfolioRiskSnapshot> createWriter(WriterInitContext context) {
        return new InfluxLineBatchWriter<>(
                influxUrl,
                org,
                bucket,
                token,
                batchSize,
                flushIntervalMs,
                InfluxLineProtocolEncoder::encodePortfolioRisk,
                null);
    }
}
