package com.crypto.monitor.collector.binance;

import com.crypto.monitor.collector.kafka.KafkaAggTradePublisher;
import com.crypto.monitor.common.config.KafkaTopics;
import com.crypto.monitor.common.model.AggTradeEvent;
import java.net.InetSocketAddress;
import java.net.ProxySelector;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Streams Binance Spot combined {@code @aggTrade} WebSocket feeds into Kafka.
 */
public final class BinanceKafkaCollector {

    private static final Logger LOG = LoggerFactory.getLogger(BinanceKafkaCollector.class);
    private static final long STATS_INTERVAL_MS = 10_000L;
    private static final long INITIAL_BACKOFF_MS = 1_000L;
    private static final long MAX_BACKOFF_MS = 30_000L;

    private final BinanceAggTradeParser parser = new BinanceAggTradeParser();

    public record Options(
            List<String> symbols,
            String kafkaBootstrap,
            String kafkaTopic,
            String wsBaseUrl,
            String proxyUri,
            long maxMessages,
            int timeoutSeconds) {

        public static Options fromArgsAndEnv(String[] args) {
            String symbolsRaw = envOrDefault("BINANCE_SYMBOLS", "BTCUSDT,ETHUSDT");
            String kafkaBootstrap = envOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
            String kafkaTopic = envOrDefault("KAFKA_TRADES_TOPIC", KafkaTopics.AGG_TRADES);
            String wsBaseUrl = null;
            String proxyUri = firstNonBlank(
                    System.getenv("BINANCE_PROXY_URI"),
                    System.getenv("HTTPS_PROXY"),
                    System.getenv("HTTP_PROXY"));
            long maxMessages = Long.parseLong(envOrDefault("BINANCE_MAX_MESSAGES", "0"));
            int timeoutSeconds = Integer.parseInt(envOrDefault("BINANCE_TIMEOUT_SECONDS", "20"));

            for (int i = 0; i < args.length; i++) {
                String arg = args[i];
                if (arg.startsWith("--symbols=")) {
                    symbolsRaw = arg.substring("--symbols=".length());
                } else if ("--symbols".equals(arg) && i + 1 < args.length) {
                    symbolsRaw = args[++i];
                } else if (arg.startsWith("--kafka-bootstrap=")) {
                    kafkaBootstrap = arg.substring("--kafka-bootstrap=".length());
                } else if ("--kafka-bootstrap".equals(arg) && i + 1 < args.length) {
                    kafkaBootstrap = args[++i];
                } else if (arg.startsWith("--kafka-topic=")) {
                    kafkaTopic = arg.substring("--kafka-topic=".length());
                } else if ("--kafka-topic".equals(arg) && i + 1 < args.length) {
                    kafkaTopic = args[++i];
                } else if (arg.startsWith("--ws-base-url=")) {
                    wsBaseUrl = arg.substring("--ws-base-url=".length());
                } else if ("--ws-base-url".equals(arg) && i + 1 < args.length) {
                    wsBaseUrl = args[++i];
                } else if (arg.startsWith("--proxy=")) {
                    proxyUri = arg.substring("--proxy=".length());
                } else if ("--proxy".equals(arg) && i + 1 < args.length) {
                    proxyUri = args[++i];
                } else if (arg.startsWith("--max-messages=")) {
                    maxMessages = Long.parseLong(arg.substring("--max-messages=".length()));
                } else if ("--max-messages".equals(arg) && i + 1 < args.length) {
                    maxMessages = Long.parseLong(args[++i]);
                } else if (arg.startsWith("--timeout-seconds=")) {
                    timeoutSeconds = Integer.parseInt(arg.substring("--timeout-seconds=".length()));
                } else if ("--timeout-seconds".equals(arg) && i + 1 < args.length) {
                    timeoutSeconds = Integer.parseInt(args[++i]);
                } else {
                    throw new IllegalArgumentException("Unknown or incomplete argument: " + arg);
                }
            }

            List<String> symbols = Arrays.stream(symbolsRaw.split(","))
                    .map(String::trim)
                    .filter(s -> !s.isEmpty())
                    .map(s -> s.toUpperCase(Locale.ROOT))
                    .toList();
            if (symbols.isEmpty()) {
                throw new IllegalArgumentException("At least one symbol must be configured");
            }

            return new Options(
                    symbols,
                    kafkaBootstrap,
                    kafkaTopic,
                    wsBaseUrl,
                    proxyUri,
                    maxMessages,
                    timeoutSeconds);
        }
    }

    public boolean run(String[] args) {
        Options options = Options.fromArgsAndEnv(args);
        HttpClient client = buildHttpClient(options);
        List<String> wsBaseCandidates = buildWsCandidates(options);

        AtomicBoolean stopRequested = new AtomicBoolean(false);
        CountDownLatch stoppedLatch = new CountDownLatch(1);
        AtomicLong receivedCount = new AtomicLong(0);
        AtomicLong latestFeedLagMs = new AtomicLong(0);

        try (KafkaAggTradePublisher publisher = new KafkaAggTradePublisher(
                options.kafkaBootstrap(), options.kafkaTopic())) {

            Thread shutdownHook = new Thread(() -> {
                stopRequested.set(true);
                try {
                    stoppedLatch.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, "collector-shutdown");
            Runtime.getRuntime().addShutdownHook(shutdownHook);

            LOG.info(
                    "Starting Binance Kafka collector (symbols={}, topic={}, bootstrap={}, maxMessages={})",
                    options.symbols(),
                    options.kafkaTopic(),
                    options.kafkaBootstrap(),
                    options.maxMessages());

            long backoffMs = INITIAL_BACKOFF_MS;
            int candidateIdx = 0;

            try {
                while (!stopRequested.get()) {
                    String wsBase = wsBaseCandidates.get(candidateIdx % wsBaseCandidates.size());
                    URI wsUri = BinanceEndpoints.combinedAggTradeStreamUri(wsBase, options.symbols());

                    boolean cleanStop = streamOnce(
                            client,
                            wsUri,
                            options,
                            publisher,
                            stopRequested,
                            receivedCount,
                            latestFeedLagMs);

                    if (cleanStop || stopRequested.get()
                            || (options.maxMessages() > 0 && receivedCount.get() >= options.maxMessages())) {
                        break;
                    }

                    candidateIdx++;
                    LOG.warn("Stream disconnected; reconnecting in {} ms", backoffMs);
                    try {
                        Thread.sleep(backoffMs);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                    backoffMs = Math.min(backoffMs * 2, MAX_BACKOFF_MS);
                }
            } finally {
                stoppedLatch.countDown();
                try {
                    Runtime.getRuntime().removeShutdownHook(shutdownHook);
                } catch (IllegalStateException ignored) {
                    // JVM shutdown already in progress
                }
            }

            LOG.info(
                    "Collector stopping: received={}, kafkaSent={}, kafkaFailed={}",
                    receivedCount.get(),
                    publisher.getSentCount(),
                    publisher.getFailedCount());
            return receivedCount.get() > 0 && publisher.getFailedCount() == 0;
        }
    }

    private boolean streamOnce(
            HttpClient client,
            URI wsUri,
            Options options,
            KafkaAggTradePublisher publisher,
            AtomicBoolean stopRequested,
            AtomicLong receivedCount,
            AtomicLong latestFeedLagMs) {
        CompletableFuture<Boolean> sessionDone = new CompletableFuture<>();
        AtomicBoolean closing = new AtomicBoolean(false);
        AtomicLong lastStatsLogMs = new AtomicLong(System.currentTimeMillis());
        StringBuilder frameBuffer = new StringBuilder();

        WebSocket.Listener listener = new WebSocket.Listener() {
            @Override
            public void onOpen(WebSocket webSocket) {
                LOG.info("Connected to Binance combined stream {}", wsUri);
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
                    publisher.publish(event);
                    long received = receivedCount.incrementAndGet();
                    long lagMs = receiveTime - event.getTradeTime();
                    latestFeedLagMs.set(lagMs);

                    if (received <= 4) {
                        LOG.info(
                                "Sample event [{}] symbol={} id={} price={} qty={} feedLagMs={}",
                                received,
                                event.getSymbol(),
                                event.getAggTradeId(),
                                event.getPrice(),
                                event.getQuantity(),
                                lagMs);
                    }

                    long prevLog = lastStatsLogMs.get();
                    if (receiveTime - prevLog >= STATS_INTERVAL_MS
                            && lastStatsLogMs.compareAndSet(prevLog, receiveTime)) {
                        LOG.info(
                                "Collector stats: received={}, kafkaSent={}, kafkaFailed={}, latestFeedLagMs={}",
                                received,
                                publisher.getSentCount(),
                                publisher.getFailedCount(),
                                lagMs);
                    }

                    if (options.maxMessages() > 0 && received >= options.maxMessages()) {
                        if (closing.compareAndSet(false, true)) {
                            webSocket.sendClose(WebSocket.NORMAL_CLOSURE, "Reached maxMessages")
                                    .whenComplete((ws, err) -> sessionDone.complete(true));
                        }
                        return null;
                    }
                } catch (Exception e) {
                    LOG.warn("Skipping unparseable WebSocket message: {}", e.getMessage());
                }

                if (stopRequested.get()) {
                    if (closing.compareAndSet(false, true)) {
                        webSocket.sendClose(WebSocket.NORMAL_CLOSURE, "Shutdown requested")
                                .whenComplete((ws, err) -> sessionDone.complete(true));
                    }
                    return null;
                }

                webSocket.request(1);
                return null;
            }

            @Override
            public CompletionStage<?> onPing(WebSocket webSocket, ByteBuffer message) {
                webSocket.request(1);
                return webSocket.sendPong(message);
            }

            @Override
            public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
                LOG.info("WebSocket closed (status={}, reason={})", statusCode, reason);
                sessionDone.complete(stopRequested.get() || closing.get());
                return null;
            }

            @Override
            public void onError(WebSocket webSocket, Throwable error) {
                if (closing.get() || stopRequested.get()) {
                    sessionDone.complete(true);
                    return;
                }
                LOG.warn("WebSocket error on {}: {}", wsUri, error.toString());
                sessionDone.complete(false);
            }
        };

        WebSocket webSocket = null;
        try {
            webSocket = client.newWebSocketBuilder()
                    .connectTimeout(Duration.ofSeconds(options.timeoutSeconds()))
                    .buildAsync(wsUri, listener)
                    .get(options.timeoutSeconds(), TimeUnit.SECONDS);

            while (!sessionDone.isDone()) {
                if (stopRequested.get() && closing.compareAndSet(false, true)) {
                    webSocket.sendClose(WebSocket.NORMAL_CLOSURE, "Shutdown requested")
                            .whenComplete((ws, err) -> sessionDone.complete(true));
                    break;
                }
                try {
                    return sessionDone.get(500, TimeUnit.MILLISECONDS);
                } catch (java.util.concurrent.TimeoutException ignored) {
                    // Poll stopRequested flag cleanly
                }
            }
            return sessionDone.get(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            LOG.warn("Failed on WebSocket session {}: {}", wsUri, e.toString());
            if (webSocket != null) {
                webSocket.abort();
            }
            return stopRequested.get();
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

    private static List<String> buildWsCandidates(Options options) {
        if (options.wsBaseUrl() != null && !options.wsBaseUrl().isBlank()) {
            return List.of(options.wsBaseUrl().trim());
        }
        return List.of(BinanceEndpoints.PRIMARY_WS_BASE_URL, BinanceEndpoints.VISION_WS_BASE_URL);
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
