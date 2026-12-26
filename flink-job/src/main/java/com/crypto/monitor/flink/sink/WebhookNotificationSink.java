package com.crypto.monitor.flink.sink;

import com.crypto.monitor.common.model.ThresholdAlert;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Rate-limited HTTP webhook notification {@link Sink} for {@link ThresholdAlert} records.
 * Skips same-{@code windowEnd} late re-fires ({@code shouldNotify == false}) and caps outbound
 * notifications per minute so bursty markets cannot flood external endpoints or stall Flink.
 */
public class WebhookNotificationSink implements Sink<ThresholdAlert> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(WebhookNotificationSink.class);

    private final String webhookUrl;
    private final int maxNotificationsPerMinute;
    private final long timeoutMs;

    public WebhookNotificationSink(
            String webhookUrl,
            int maxNotificationsPerMinute,
            long timeoutMs) {
        this.webhookUrl = InfluxLineBatchWriter.requireNonBlank(webhookUrl, "webhookUrl");
        if (maxNotificationsPerMinute <= 0) {
            throw new IllegalArgumentException("maxNotificationsPerMinute must be positive");
        }
        if (timeoutMs <= 0) {
            throw new IllegalArgumentException("timeoutMs must be positive");
        }
        this.maxNotificationsPerMinute = maxNotificationsPerMinute;
        this.timeoutMs = timeoutMs;
    }

    @Override
    public SinkWriter<ThresholdAlert> createWriter(WriterInitContext context) {
        return new WebhookWriter(webhookUrl, maxNotificationsPerMinute, timeoutMs);
    }

    static final class WebhookWriter implements SinkWriter<ThresholdAlert> {

        private static final long ONE_MINUTE_MS = 60_000L;

        private final URI endpoint;
        private final int maxPerMinute;
        private final long timeoutMs;
        private final HttpClient httpClient;
        private final ObjectMapper objectMapper = new ObjectMapper();
        private final Deque<Long> sentTimestamps = new ArrayDeque<>();
        private long deliveredCount;
        private long skippedLateCount;
        private long rateLimitedCount;
        private long failedCount;

        WebhookWriter(String webhookUrl, int maxPerMinute, long timeoutMs) {
            this.endpoint = URI.create(webhookUrl);
            this.maxPerMinute = maxPerMinute;
            this.timeoutMs = timeoutMs;
            this.httpClient = HttpClient.newBuilder()
                    .connectTimeout(Duration.ofMillis(timeoutMs))
                    .build();
        }

        @Override
        public void write(ThresholdAlert alert, Context context) {
            if (alert == null) {
                return;
            }
            if (!alert.isShouldNotify()) {
                skippedLateCount++;
                return;
            }

            long now = System.currentTimeMillis();
            while (!sentTimestamps.isEmpty() && (now - sentTimestamps.peekFirst()) >= ONE_MINUTE_MS) {
                sentTimestamps.pollFirst();
            }
            if (sentTimestamps.size() >= maxPerMinute) {
                rateLimitedCount++;
                if (rateLimitedCount == 1 || rateLimitedCount % 20 == 0) {
                    LOG.warn(
                            "Webhook notification rate limit reached ({}/min); dropped count={}",
                            maxPerMinute,
                            rateLimitedCount);
                }
                return;
            }

            try {
                String body = buildPayload(alert);
                HttpRequest request = HttpRequest.newBuilder(endpoint)
                        .timeout(Duration.ofMillis(timeoutMs))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(body))
                        .build();

                HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
                if (response.statusCode() >= 200 && response.statusCode() < 300) {
                    sentTimestamps.addLast(now);
                    deliveredCount++;
                } else {
                    failedCount++;
                    LOG.warn(
                            "Webhook notification returned HTTP {} for symbol={} rule={}",
                            response.statusCode(),
                            alert.getSymbol(),
                            alert.getRuleName());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                failedCount++;
            } catch (Exception e) {
                failedCount++;
                LOG.warn(
                        "Webhook notification failed for symbol={} rule={}: {}",
                        alert.getSymbol(),
                        alert.getRuleName(),
                        e.getMessage());
            }
        }

        @Override
        public void flush(boolean endOfInput) {
        }

        @Override
        public void close() {
            LOG.info(
                    "WebhookNotificationSink stats: delivered={}, skippedLate={}, rateLimited={}, failed={}",
                    deliveredCount,
                    skippedLateCount,
                    rateLimitedCount,
                    failedCount);
        }

        private String buildPayload(ThresholdAlert alert) throws Exception {
            String summary = String.format(
                    "[%s] %s %s (v%d) observed=%s threshold=%s windowEnd=%d backfilled=%s",
                    alert.getSeverity(),
                    alert.getSymbol(),
                    alert.getRuleName(),
                    alert.getRuleVersion(),
                    alert.getObservedValue() != null ? alert.getObservedValue().toPlainString() : "0",
                    alert.getThreshold() != null ? alert.getThreshold().toPlainString() : "0",
                    alert.getWindowEnd(),
                    alert.isContainsBackfilled());

            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("text", summary);
            payload.put("symbol", alert.getSymbol());
            payload.put("ruleName", alert.getRuleName());
            payload.put("ruleVersion", alert.getRuleVersion());
            payload.put("severity", alert.getSeverity());
            payload.put("observedValue", alert.getObservedValue());
            payload.put("threshold", alert.getThreshold());
            payload.put("windowStart", alert.getWindowStart());
            payload.put("windowEnd", alert.getWindowEnd());
            payload.put("containsBackfilled", alert.isContainsBackfilled());
            return objectMapper.writeValueAsString(payload);
        }
    }
}
