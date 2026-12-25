package com.crypto.monitor.collector.binance;

import com.crypto.monitor.common.model.AggTradeEvent;
import java.net.InetSocketAddress;
import java.net.ProxySelector;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stage 0 connectivity verifier for Binance Spot REST (/api/v3/aggTrades) and WebSocket (@aggTrade).
 */
public final class BinanceConnectivityChecker {

    private static final Logger LOG = LoggerFactory.getLogger(BinanceConnectivityChecker.class);

    private final BinanceAggTradeParser parser = new BinanceAggTradeParser();

    public record Options(
            String symbol,
            int maxMessages,
            int timeoutSeconds,
            int restLimit,
            String wsBaseUrl,
            String restBaseUrl,
            String proxyUri) {

        public static Options fromArgsAndEnv(String[] args) {
            String symbol = envOrDefault("BINANCE_SYMBOL", "BTCUSDT");
            int maxMessages = Integer.parseInt(envOrDefault("BINANCE_MAX_MESSAGES", "5"));
            int timeoutSeconds = Integer.parseInt(envOrDefault("BINANCE_TIMEOUT_SECONDS", "20"));
            int restLimit = 3;
            String wsBaseUrl = null;
            String restBaseUrl = null;
            String proxyUri = firstNonBlank(
                    System.getenv("BINANCE_PROXY_URI"),
                    System.getenv("HTTPS_PROXY"),
                    System.getenv("HTTP_PROXY"));

            for (int i = 0; i < args.length; i++) {
                String arg = args[i];
                if (arg.startsWith("--symbol=")) {
                    symbol = arg.substring("--symbol=".length());
                } else if ("--symbol".equals(arg) && i + 1 < args.length) {
                    symbol = args[++i];
                } else if (arg.startsWith("--max-messages=")) {
                    maxMessages = Integer.parseInt(arg.substring("--max-messages=".length()));
                } else if ("--max-messages".equals(arg) && i + 1 < args.length) {
                    maxMessages = Integer.parseInt(args[++i]);
                } else if (arg.startsWith("--timeout-seconds=")) {
                    timeoutSeconds = Integer.parseInt(arg.substring("--timeout-seconds=".length()));
                } else if ("--timeout-seconds".equals(arg) && i + 1 < args.length) {
                    timeoutSeconds = Integer.parseInt(args[++i]);
                } else if (arg.startsWith("--rest-limit=")) {
                    restLimit = Integer.parseInt(arg.substring("--rest-limit=".length()));
                } else if ("--rest-limit".equals(arg) && i + 1 < args.length) {
                    restLimit = Integer.parseInt(args[++i]);
                } else if (arg.startsWith("--ws-base-url=")) {
                    wsBaseUrl = arg.substring("--ws-base-url=".length());
                } else if ("--ws-base-url".equals(arg) && i + 1 < args.length) {
                    wsBaseUrl = args[++i];
                } else if (arg.startsWith("--rest-base-url=")) {
                    restBaseUrl = arg.substring("--rest-base-url=".length());
                } else if ("--rest-base-url".equals(arg) && i + 1 < args.length) {
                    restBaseUrl = args[++i];
                } else if (arg.startsWith("--proxy=")) {
                    proxyUri = arg.substring("--proxy=".length());
                } else if ("--proxy".equals(arg) && i + 1 < args.length) {
                    proxyUri = args[++i];
                } else {
                    throw new IllegalArgumentException("Unknown or incomplete argument: " + arg);
                }
            }

            return new Options(
                    symbol.trim().toUpperCase(Locale.ROOT),
                    maxMessages,
                    timeoutSeconds,
                    restLimit,
                    wsBaseUrl,
                    restBaseUrl,
                    proxyUri);
        }
    }

    private record EndpointPair(String label, String restBaseUrl, String wsBaseUrl) {
    }

    public boolean run(String[] args) {
        Options options = Options.fromArgsAndEnv(args);
        HttpClient client = buildHttpClient(options);

        List<EndpointPair> candidates = buildEndpointCandidates(options);
        for (EndpointPair candidate : candidates) {
            LOG.info(
                    "Checking Binance connectivity via {} endpoint (symbol={}, restBase={}, wsBase={})",
                    candidate.label(),
                    options.symbol(),
                    candidate.restBaseUrl(),
                    candidate.wsBaseUrl());

            boolean restOk = checkRestEndpoint(client, candidate.restBaseUrl(), options);
            boolean wsOk = checkWebSocketEndpoint(client, candidate.wsBaseUrl(), options);
            if (restOk && wsOk) {
                LOG.info("Binance connectivity check PASSED via {} endpoint.", candidate.label());
                return true;
            }
            LOG.warn(
                    "Endpoint {} check incomplete (restOk={}, wsOk={}); trying next candidate if available.",
                    candidate.label(),
                    restOk,
                    wsOk);
        }

        LOG.error("Binance connectivity check FAILED across all endpoint candidates.");
        return false;
    }

    private boolean checkRestEndpoint(HttpClient client, String restBaseUrl, Options options) {
        URI restUri = BinanceEndpoints.aggTradesRestUri(restBaseUrl, options.symbol(), options.restLimit());
        HttpRequest request = HttpRequest.newBuilder(restUri)
                .timeout(Duration.ofSeconds(options.timeoutSeconds()))
                .GET()
                .build();

        long startMs = System.currentTimeMillis();
        try {
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            long elapsedMs = System.currentTimeMillis() - startMs;
            if (response.statusCode() != 200) {
                LOG.warn("REST {} returned HTTP {} in {} ms", restUri, response.statusCode(), elapsedMs);
                return false;
            }

            long receiveTime = System.currentTimeMillis();
            List<AggTradeEvent> trades = parser.parseRestResponse(response.body(), options.symbol(), receiveTime);
            LOG.info("REST {} -> HTTP 200 ({} ms, {} trades)", restUri, elapsedMs, trades.size());
            for (AggTradeEvent trade : trades) {
                LOG.info(
                        "REST sample: symbol={} id={} price={} qty={} tradeTime={} buyerIsMaker={}",
                        trade.getSymbol(),
                        trade.getAggTradeId(),
                        trade.getPrice(),
                        trade.getQuantity(),
                        trade.getTradeTime(),
                        trade.isBuyerIsMaker());
            }
            return !trades.isEmpty();
        } catch (Exception e) {
            LOG.warn("REST check failed for {}: {}", restUri, e.toString());
            return false;
        }
    }

    private boolean checkWebSocketEndpoint(HttpClient client, String wsBaseUrl, Options options) {
        URI wsUri = BinanceEndpoints.aggTradeStreamUri(wsBaseUrl, options.symbol());
        CompletableFuture<Void> doneFuture = new CompletableFuture<>();
        AtomicInteger receivedCount = new AtomicInteger(0);
        AtomicBoolean closing = new AtomicBoolean(false);
        StringBuilder frameBuffer = new StringBuilder();

        WebSocket.Listener listener = new WebSocket.Listener() {
            @Override
            public void onOpen(WebSocket webSocket) {
                LOG.info("WebSocket connected to {}", wsUri);
                webSocket.request(1);
            }

            @Override
            public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
                frameBuffer.append(data);
                if (!last) {
                    webSocket.request(1);
                    return null;
                }

                String payload = frameBuffer.toString();
                frameBuffer.setLength(0);
                long receiveTime = System.currentTimeMillis();
                try {
                    AggTradeEvent event = parser.parseWebSocketMessage(payload, receiveTime);
                    int count = receivedCount.incrementAndGet();
                    long feedLagMs = receiveTime - event.getTradeTime();
                    LOG.info(
                            "WS [{}] symbol={} id={} price={} qty={} tradeTime={} buyerIsMaker={} feedLagMs={}",
                            count,
                            event.getSymbol(),
                            event.getAggTradeId(),
                            event.getPrice(),
                            event.getQuantity(),
                            event.getTradeTime(),
                            event.isBuyerIsMaker(),
                            feedLagMs);

                    if (options.maxMessages() > 0 && count >= options.maxMessages()) {
                        if (closing.compareAndSet(false, true)) {
                            webSocket.sendClose(WebSocket.NORMAL_CLOSURE, "Stage 0 check complete")
                                    .whenComplete((ws, err) -> doneFuture.complete(null));
                        }
                        return null;
                    }
                } catch (Exception e) {
                    LOG.warn("Failed to parse WebSocket message: {}", e.getMessage());
                }
                webSocket.request(1);
                return null;
            }

            @Override
            public CompletionStage<?> onPing(WebSocket webSocket, ByteBuffer message) {
                LOG.debug("Received WebSocket ping frame; sending pong");
                webSocket.request(1);
                return webSocket.sendPong(message);
            }

            @Override
            public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
                LOG.info("WebSocket closed (status={}, reason={})", statusCode, reason);
                doneFuture.complete(null);
                return null;
            }

            @Override
            public void onError(WebSocket webSocket, Throwable error) {
                if (closing.get()) {
                    LOG.debug("WebSocket error during shutdown on {}: {}", wsUri, error.toString());
                    doneFuture.complete(null);
                    return;
                }
                LOG.warn("WebSocket error on {}: {}", wsUri, error.toString());
                doneFuture.completeExceptionally(error);
            }
        };

        WebSocket webSocket = null;
        try {
            webSocket = client.newWebSocketBuilder()
                    .connectTimeout(Duration.ofSeconds(options.timeoutSeconds()))
                    .buildAsync(wsUri, listener)
                    .get(options.timeoutSeconds(), TimeUnit.SECONDS);

            if (options.maxMessages() <= 0) {
                WebSocket activeSocket = webSocket;
                Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                    activeSocket.sendClose(WebSocket.NORMAL_CLOSURE, "Shutdown requested");
                    doneFuture.complete(null);
                }));
                doneFuture.get();
            } else {
                doneFuture.get(options.timeoutSeconds(), TimeUnit.SECONDS);
            }
            return receivedCount.get() > 0;
        } catch (Exception e) {
            LOG.warn("WebSocket check failed for {}: {}", wsUri, e.toString());
            if (webSocket != null) {
                webSocket.abort();
            }
            return false;
        }
    }

    private static HttpClient buildHttpClient(Options options) {
        HttpClient.Builder builder = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(options.timeoutSeconds()));

        if (options.proxyUri() != null && !options.proxyUri().isBlank()) {
            URI proxy = URI.create(options.proxyUri().trim());
            int port = proxy.getPort() > 0 ? proxy.getPort() : 80;
            builder.proxy(ProxySelector.of(new InetSocketAddress(proxy.getHost(), port)));
            LOG.info("Using HTTP proxy {}:{}", proxy.getHost(), port);
        } else {
            builder.proxy(ProxySelector.getDefault());
        }
        return builder.build();
    }

    private static List<EndpointPair> buildEndpointCandidates(Options options) {
        List<EndpointPair> candidates = new ArrayList<>();
        if (options.wsBaseUrl() != null || options.restBaseUrl() != null) {
            String rest = options.restBaseUrl() != null
                    ? options.restBaseUrl()
                    : BinanceEndpoints.PRIMARY_REST_BASE_URL;
            String ws = options.wsBaseUrl() != null
                    ? options.wsBaseUrl()
                    : BinanceEndpoints.PRIMARY_WS_BASE_URL;
            candidates.add(new EndpointPair("custom", rest, ws));
            return candidates;
        }

        candidates.add(new EndpointPair(
                "primary",
                BinanceEndpoints.PRIMARY_REST_BASE_URL,
                BinanceEndpoints.PRIMARY_WS_BASE_URL));
        candidates.add(new EndpointPair(
                "vision-fallback",
                BinanceEndpoints.VISION_REST_BASE_URL,
                BinanceEndpoints.VISION_WS_BASE_URL));
        return candidates;
    }

    private static String envOrDefault(String key, String defaultValue) {
        String value = System.getenv(key);
        return (value == null || value.isBlank()) ? defaultValue : value.trim();
    }

    private static String firstNonBlank(String... values) {
        for (String value : values) {
            if (value != null && !value.isBlank()) {
                return value.trim();
            }
        }
        return null;
    }
}
