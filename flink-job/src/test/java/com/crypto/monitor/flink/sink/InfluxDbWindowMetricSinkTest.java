package com.crypto.monitor.flink.sink;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.crypto.monitor.common.model.PipelineHealthEvent;
import com.crypto.monitor.common.model.WindowMetric;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.junit.jupiter.api.Test;

class InfluxDbWindowMetricSinkTest {

    @Test
    void batchesRetriesTransientErrorsAndFlushesOnClose() throws Exception {
        AtomicInteger attempts = new AtomicInteger(0);
        List<String> receivedBodies = new ArrayList<>();
        List<String> authHeaders = new ArrayList<>();
        List<String> queries = new ArrayList<>();

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v2/write", exchange -> {
            byte[] bytes = exchange.getRequestBody().readAllBytes();
            int call = attempts.incrementAndGet();
            authHeaders.add(exchange.getRequestHeaders().getFirst("Authorization"));
            queries.add(exchange.getRequestURI().getQuery());
            if (call == 1) {
                exchange.sendResponseHeaders(503, -1);
                exchange.close();
                return;
            }
            receivedBodies.add(new String(bytes, StandardCharsets.UTF_8));
            exchange.sendResponseHeaders(204, -1);
            exchange.close();
        });
        server.start();

        try {
            String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
            InfluxDbWindowMetricSink sink = new InfluxDbWindowMetricSink(
                    baseUrl,
                    "crypto-monitor",
                    "window_metrics",
                    "test-token",
                    2,
                    60_000L);

            try (SinkWriter<WindowMetric> writer = sink.createWriter(null)) {
                writer.write(sampleMetric("BTCUSDT", 1000L), null);
                assertThat(attempts.get()).isEqualTo(0);

                // Second write triggers batchSize=2 flush; first attempt returns 503, retry returns 204
                writer.write(sampleMetric("ETHUSDT", 2000L), null);
                assertThat(attempts.get()).isEqualTo(2);
                assertThat(receivedBodies).hasSize(1);
                assertThat(receivedBodies.get(0)).contains("symbol=BTCUSDT", "symbol=ETHUSDT");

                // Third write flushed by close()
                writer.write(sampleMetric("BTCUSDT", 3000L), null);
                assertThat(attempts.get()).isEqualTo(2);
            }

            assertThat(attempts.get()).isEqualTo(3);
            assertThat(receivedBodies).hasSize(2);
            assertThat(authHeaders).containsOnly("Token test-token");
            assertThat(queries).containsOnly("org=crypto-monitor&bucket=window_metrics&precision=ms");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void writesPipelineHealthPointsToConfiguredHealthBucket() throws Exception {
        List<String> receivedBodies = new ArrayList<>();
        List<String> queries = new ArrayList<>();

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v2/write", exchange -> {
            byte[] bytes = exchange.getRequestBody().readAllBytes();
            queries.add(exchange.getRequestURI().getQuery());
            receivedBodies.add(new String(bytes, StandardCharsets.UTF_8));
            exchange.sendResponseHeaders(204, -1);
            exchange.close();
        });
        server.start();

        try {
            String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
            InfluxDbPipelineHealthSink sink = new InfluxDbPipelineHealthSink(
                    baseUrl,
                    "crypto-monitor",
                    "pipeline_health",
                    "health-token",
                    1,
                    1000L);

            try (SinkWriter<PipelineHealthEvent> writer = sink.createWriter(null)) {
                writer.write(PipelineHealthEvent.lateEvent("BTCUSDT", "flink-job", 1735100010000L, 1L, 12000L), null);
            }

            assertThat(queries).containsOnly("org=crypto-monitor&bucket=pipeline_health&precision=ms");
            assertThat(receivedBodies).containsExactly(
                    "pipeline_health,symbol=BTCUSDT,event_type=LATE_EVENT,source=flink-job late_count=1i,stale_ms=12000i 1735100010000");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void throwsOnNonRetryableClientError() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v2/write", exchange -> {
            byte[] msg = "bad token".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(401, msg.length);
            exchange.getResponseBody().write(msg);
            exchange.close();
        });
        server.start();

        try {
            String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
            InfluxDbWindowMetricSink sink = new InfluxDbWindowMetricSink(
                    baseUrl,
                    "crypto-monitor",
                    "window_metrics",
                    "bad-token",
                    1,
                    1000L);
            SinkWriter<WindowMetric> writer = sink.createWriter(null);

            assertThatThrownBy(() -> writer.write(sampleMetric("BTCUSDT", 1000L), null))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("HTTP 401");
        } finally {
            server.stop(0);
        }
    }

    private static WindowMetric sampleMetric(String symbol, long windowEnd) {
        return new WindowMetric(
                symbol,
                "1m",
                windowEnd - 60_000L,
                windowEnd,
                windowEnd + 2000L,
                new BigDecimal("100.00"),
                new BigDecimal("100.50"),
                new BigDecimal("100.80"),
                new BigDecimal("99.90"),
                new BigDecimal("5.0"),
                new BigDecimal("501.0"),
                10L,
                new BigDecimal("0.00500000"),
                new BigDecimal("100.20000000"),
                false);
    }
}
