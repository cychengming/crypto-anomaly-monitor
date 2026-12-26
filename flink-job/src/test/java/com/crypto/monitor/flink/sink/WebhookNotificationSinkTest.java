package com.crypto.monitor.flink.sink;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.model.ThresholdAlert;
import com.sun.net.httpserver.HttpServer;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.junit.jupiter.api.Test;

class WebhookNotificationSinkTest {

    @Test
    void deliversEligibleAlertsSkipsLateUpdatesAndEnforcesPerMinuteRateLimit() throws Exception {
        List<String> payloads = new CopyOnWriteArrayList<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/webhook", exchange -> {
            byte[] bytes = exchange.getRequestBody().readAllBytes();
            payloads.add(new String(bytes, StandardCharsets.UTF_8));
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.start();

        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/webhook";
            WebhookNotificationSink sink = new WebhookNotificationSink(url, 2, 2_000L);

            try (SinkWriter<ThresholdAlert> writer = sink.createWriter(null)) {
                // Late update (shouldNotify = false) must NOT trigger an HTTP webhook
                writer.write(alert("BTCUSDT", 100_000L, false), null);
                assertThat(payloads).isEmpty();

                // First two eligible alerts succeed within 2/min limit
                writer.write(alert("BTCUSDT", 110_000L, true), null);
                writer.write(alert("ETHUSDT", 120_000L, true), null);

                // Third alert within 1 minute exceeds limit=2 -> dropped cleanly without error
                writer.write(alert("SOLUSDT", 130_000L, true), null);
            }

            assertThat(payloads).hasSize(2);
            assertThat(payloads.get(0)).contains("BTCUSDT", "FIXED_PRICE_MOVE_1M", "CRITICAL");
            assertThat(payloads.get(1)).contains("ETHUSDT");
        } finally {
            server.stop(0);
        }
    }

    private static ThresholdAlert alert(String symbol, long windowEnd, boolean shouldNotify) {
        return new ThresholdAlert(
                symbol,
                "FIXED_PRICE_MOVE_1M",
                2,
                "CRITICAL",
                windowEnd,
                windowEnd - 60_000L,
                windowEnd,
                new BigDecimal("0.0125"),
                new BigDecimal("0.0050"),
                false,
                windowEnd + 1_000L,
                !shouldNotify,
                shouldNotify,
                60_000L,
                windowEnd + 900L);
    }
}
