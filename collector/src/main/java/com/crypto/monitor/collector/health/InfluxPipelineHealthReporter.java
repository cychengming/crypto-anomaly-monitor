package com.crypto.monitor.collector.health;

import com.crypto.monitor.common.model.PipelineHealthEvent;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Best-effort InfluxDB 2.x reporter for collector {@code pipeline_health} telemetry.
 */
public class InfluxPipelineHealthReporter {

    private static final Logger LOG = LoggerFactory.getLogger(InfluxPipelineHealthReporter.class);

    @FunctionalInterface
    public interface HealthSink {
        void report(PipelineHealthEvent event);
    }

    private final boolean enabled;
    private final URI writeUri;
    private final String authHeader;
    private final HttpClient httpClient;

    public InfluxPipelineHealthReporter(
            boolean enabled,
            String influxUrl,
            String org,
            String bucket,
            String token) {
        this.enabled = enabled;
        if (enabled) {
            String base = influxUrl.endsWith("/") ? influxUrl.substring(0, influxUrl.length() - 1) : influxUrl;
            this.writeUri = URI.create(
                    base + "/api/v2/write?org=" + URLEncoder.encode(org, StandardCharsets.UTF_8)
                            + "&bucket=" + URLEncoder.encode(bucket, StandardCharsets.UTF_8)
                            + "&precision=ms");
            this.authHeader = "Token " + token;
            this.httpClient = HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(3))
                    .build();
        } else {
            this.writeUri = null;
            this.authHeader = null;
            this.httpClient = null;
        }
    }

    public void report(PipelineHealthEvent event) {
        if (event == null) {
            return;
        }
        LOG.warn(
                "[COLLECTOR_HEALTH] symbol={} eventType={} gapFrom={} gapTo={} reconnectCount={} staleMs={}",
                event.getSymbol(),
                event.getEventType(),
                event.getGapFromId(),
                event.getGapToId(),
                event.getReconnectCount(),
                event.getStaleMs());
        if (!enabled) {
            return;
        }
        String line = encodeLine(event);
        HttpRequest request = HttpRequest.newBuilder(writeUri)
                .timeout(Duration.ofSeconds(3))
                .header("Authorization", authHeader)
                .header("Content-Type", "text/plain; charset=utf-8")
                .POST(HttpRequest.BodyPublishers.ofString(line, StandardCharsets.UTF_8))
                .build();
        try {
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                LOG.warn("InfluxDB pipeline_health write returned HTTP {}: {}", response.statusCode(), response.body());
            }
        } catch (Exception e) {
            LOG.warn("Failed to write collector pipeline_health event: {}", e.toString());
        }
    }

    static String encodeLine(PipelineHealthEvent event) {
        StringBuilder sb = new StringBuilder(160);
        sb.append("pipeline_health");
        sb.append(",symbol=").append(escapeTag(event.getSymbol()));
        sb.append(",event_type=").append(escapeTag(event.getEventType()));
        sb.append(",source=").append(escapeTag(event.getSource()));
        sb.append(' ');

        boolean wrote = false;
        wrote = appendIntField(sb, "gap_from_id", event.getGapFromId(), wrote);
        wrote = appendIntField(sb, "gap_to_id", event.getGapToId(), wrote);
        wrote = appendIntField(sb, "late_count", event.getLateCount(), wrote);
        wrote = appendIntField(sb, "reconnect_count", event.getReconnectCount(), wrote);
        wrote = appendIntField(sb, "stale_ms", event.getStaleMs(), wrote);
        if (!wrote) {
            sb.append("reconnect_count=0i");
        }
        sb.append(' ').append(event.getEventTime());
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

    private static String escapeTag(String value) {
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
