package com.crypto.monitor.flink.sink;

import com.crypto.monitor.common.model.WindowMetric;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Batched, retry-capable Flink {@link Sink} writing {@link WindowMetric} points to InfluxDB 2.x.
 */
public class InfluxDbWindowMetricSink implements Sink<WindowMetric> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(InfluxDbWindowMetricSink.class);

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
        this.influxUrl = stripTrailingSlash(requireNonBlank(influxUrl, "influxUrl"));
        this.org = requireNonBlank(org, "org");
        this.bucket = requireNonBlank(bucket, "bucket");
        this.token = requireNonBlank(token, "token");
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
        return new InfluxWriter(influxUrl, org, bucket, token, batchSize, flushIntervalMs);
    }

    static URI buildWriteUri(String influxUrl, String org, String bucket) {
        String encodedOrg = URLEncoder.encode(org, StandardCharsets.UTF_8);
        String encodedBucket = URLEncoder.encode(bucket, StandardCharsets.UTF_8);
        return URI.create(influxUrl + "/api/v2/write?org=" + encodedOrg + "&bucket=" + encodedBucket + "&precision=ms");
    }

    private static String stripTrailingSlash(String value) {
        return value.endsWith("/") ? value.substring(0, value.length() - 1) : value;
    }

    private static String requireNonBlank(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
        return value.trim();
    }

    static final class InfluxWriter implements SinkWriter<WindowMetric> {

        private static final int MAX_ATTEMPTS = 4;
        private static final long INITIAL_BACKOFF_MS = 200L;

        private final URI writeUri;
        private final String authHeader;
        private final int batchSize;
        private final long flushIntervalMs;
        private final HttpClient httpClient;
        private final List<String> buffer;
        private long lastFlushMs;

        InfluxWriter(
                String influxUrl,
                String org,
                String bucket,
                String token,
                int batchSize,
                long flushIntervalMs) {
            this.writeUri = buildWriteUri(influxUrl, org, bucket);
            this.authHeader = "Token " + token;
            this.batchSize = batchSize;
            this.flushIntervalMs = flushIntervalMs;
            this.httpClient = HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(5))
                    .build();
            this.buffer = new ArrayList<>(batchSize);
            this.lastFlushMs = System.currentTimeMillis();
        }

        @Override
        public void write(WindowMetric metric, Context context) throws IOException, InterruptedException {
            if (metric == null) {
                return;
            }
            buffer.add(InfluxLineProtocolEncoder.encode(metric));
            long now = System.currentTimeMillis();
            if (buffer.size() >= batchSize || (now - lastFlushMs) >= flushIntervalMs) {
                flushBuffer();
            }
        }

        @Override
        public void flush(boolean endOfInput) throws IOException, InterruptedException {
            flushBuffer();
        }

        @Override
        public void close() throws Exception {
            flushBuffer();
        }

        private void flushBuffer() throws IOException, InterruptedException {
            if (buffer.isEmpty()) {
                lastFlushMs = System.currentTimeMillis();
                return;
            }

            String payload = String.join("\n", buffer);
            int count = buffer.size();
            sendWithRetry(payload);
            buffer.clear();
            lastFlushMs = System.currentTimeMillis();
            LOG.debug("Flushed {} window_metrics points to InfluxDB", count);
        }

        private void sendWithRetry(String payload) throws IOException, InterruptedException {
            long backoffMs = INITIAL_BACKOFF_MS;
            IOException lastFailure = null;

            for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
                HttpRequest request = HttpRequest.newBuilder(writeUri)
                        .timeout(Duration.ofSeconds(10))
                        .header("Authorization", authHeader)
                        .header("Content-Type", "text/plain; charset=utf-8")
                        .POST(HttpRequest.BodyPublishers.ofString(payload, StandardCharsets.UTF_8))
                        .build();
                try {
                    HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
                    int status = response.statusCode();
                    if (status >= 200 && status < 300) {
                        return;
                    }
                    boolean retryable = status == 429 || status >= 500;
                    String msg = "InfluxDB write failed with HTTP " + status + ": " + response.body();
                    if (!retryable) {
                        throw new IOException(msg);
                    }
                    lastFailure = new IOException(msg);
                } catch (IOException e) {
                    lastFailure = e;
                }

                if (attempt < MAX_ATTEMPTS) {
                    LOG.warn(
                            "InfluxDB write attempt {}/{} failed ({}); retrying in {} ms",
                            attempt,
                            MAX_ATTEMPTS,
                            lastFailure.getMessage(),
                            backoffMs);
                    Thread.sleep(backoffMs);
                    backoffMs *= 2;
                }
            }

            throw lastFailure != null ? lastFailure : new IOException("InfluxDB write failed");
        }
    }
}
