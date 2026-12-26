package com.crypto.monitor.collector.binance;

import com.crypto.monitor.collector.health.InfluxPipelineHealthReporter;
import com.crypto.monitor.collector.kafka.KafkaAggTradePublisher;
import com.crypto.monitor.common.config.KafkaTopics;
import com.crypto.monitor.common.metrics.LatencyStats;
import com.crypto.monitor.common.model.AggTradeEvent;
import com.crypto.monitor.common.model.PipelineHealthEvent;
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
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Streams Binance Spot combined {@code @aggTrade} WebSocket feeds into Kafka with
 * gap backfill, stale-feed detection, and proactive 24-hour rollover reconnects.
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
            String restBaseUrl,
            String proxyUri,
            long maxMessages,
            int timeoutSeconds,
            long rolloverSeconds,
            long staleFeedSeconds,
            long maxBackfillGapIds,
            long maxBackfillDisconnectSeconds,
            boolean healthReportingEnabled,
            String influxUrl,
            String influxOrg,
            String influxHealthBucket,
            String influxToken) {

        public static Options fromArgsAndEnv(String[] args) {
            String symbolsRaw = envOrDefault("BINANCE_SYMBOLS", "BTCUSDT,ETHUSDT");
            String kafkaBootstrap = envOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
            String kafkaTopic = envOrDefault("KAFKA_TRADES_TOPIC", KafkaTopics.AGG_TRADES);
            String wsBaseUrl = null;
            String restBaseUrl = null;
            String proxyUri = firstNonBlank(
                    System.getenv("BINANCE_PROXY_URI"),
                    System.getenv("HTTPS_PROXY"),
                    System.getenv("HTTP_PROXY"));
            long maxMessages = Long.parseLong(envOrDefault("BINANCE_MAX_MESSAGES", "0"));
            int timeoutSeconds = Integer.parseInt(envOrDefault("BINANCE_TIMEOUT_SECONDS", "20"));
            long rolloverSeconds = Long.parseLong(envOrDefault("BINANCE_ROLLOVER_SECONDS", "85800"));
            long staleFeedSeconds = Long.parseLong(envOrDefault("BINANCE_STALE_FEED_SECONDS", "30"));
            long maxBackfillGapIds = Long.parseLong(envOrDefault("BINANCE_MAX_BACKFILL_GAP_IDS", "5000"));
            long maxBackfillDisconnectSeconds = Long.parseLong(
                    envOrDefault("BINANCE_MAX_BACKFILL_DISCONNECT_SECONDS", "60"));
            boolean healthReportingEnabled = Boolean.parseBoolean(
                    envOrDefault("HEALTH_REPORTING_ENABLED", "true"));
            String influxUrl = envOrDefault("INFLUXDB_URL", "http://localhost:8086");
            String influxOrg = envOrDefault("INFLUXDB_ORG", "crypto-monitor");
            String influxHealthBucket = envOrDefault("INFLUXDB_HEALTH_BUCKET", "pipeline_health");
            String influxToken = envOrDefault("INFLUXDB_TOKEN", "crypto-monitor-dev-token");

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
                } else if (arg.startsWith("--rest-base-url=")) {
                    restBaseUrl = arg.substring("--rest-base-url=".length());
                } else if ("--rest-base-url".equals(arg) && i + 1 < args.length) {
                    restBaseUrl = args[++i];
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
                } else if (arg.startsWith("--rollover-seconds=")) {
                    rolloverSeconds = Long.parseLong(arg.substring("--rollover-seconds=".length()));
                } else if ("--rollover-seconds".equals(arg) && i + 1 < args.length) {
                    rolloverSeconds = Long.parseLong(args[++i]);
                } else if (arg.startsWith("--stale-feed-seconds=")) {
                    staleFeedSeconds = Long.parseLong(arg.substring("--stale-feed-seconds=".length()));
                } else if ("--stale-feed-seconds".equals(arg) && i + 1 < args.length) {
                    staleFeedSeconds = Long.parseLong(args[++i]);
                } else if (arg.startsWith("--max-backfill-gap-ids=")) {
                    maxBackfillGapIds = Long.parseLong(arg.substring("--max-backfill-gap-ids=".length()));
                } else if ("--max-backfill-gap-ids".equals(arg) && i + 1 < args.length) {
                    maxBackfillGapIds = Long.parseLong(args[++i]);
                } else if (arg.startsWith("--max-backfill-disconnect-seconds=")) {
                    maxBackfillDisconnectSeconds = Long.parseLong(
                            arg.substring("--max-backfill-disconnect-seconds=".length()));
                } else if ("--max-backfill-disconnect-seconds".equals(arg) && i + 1 < args.length) {
                    maxBackfillDisconnectSeconds = Long.parseLong(args[++i]);
                } else if (arg.startsWith("--health-reporting-enabled=")) {
                    healthReportingEnabled = Boolean.parseBoolean(
                            arg.substring("--health-reporting-enabled=".length()));
                } else if ("--health-reporting-enabled".equals(arg) && i + 1 < args.length) {
                    healthReportingEnabled = Boolean.parseBoolean(args[++i]);
                } else if (arg.startsWith("--influx-url=")) {
                    influxUrl = arg.substring("--influx-url=".length());
                } else if ("--influx-url".equals(arg) && i + 1 < args.length) {
                    influxUrl = args[++i];
                } else if (arg.startsWith("--influx-org=")) {
                    influxOrg = arg.substring("--influx-org=".length());
                } else if ("--influx-org".equals(arg) && i + 1 < args.length) {
                    influxOrg = args[++i];
                } else if (arg.startsWith("--influx-health-bucket=")) {
                    influxHealthBucket = arg.substring("--influx-health-bucket=".length());
                } else if ("--influx-health-bucket".equals(arg) && i + 1 < args.length) {
                    influxHealthBucket = args[++i];
                } else if (arg.startsWith("--influx-token=")) {
                    influxToken = arg.substring("--influx-token=".length());
                } else if ("--influx-token".equals(arg) && i + 1 < args.length) {
                    influxToken = args[++i];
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
                    restBaseUrl,
                    proxyUri,
                    maxMessages,
                    timeoutSeconds,
                    rolloverSeconds,
                    staleFeedSeconds,
                    maxBackfillGapIds,
                    maxBackfillDisconnectSeconds,
                    healthReportingEnabled,
                    influxUrl,
                    influxOrg,
                    influxHealthBucket,
                    influxToken);
        }
    }

    private enum SessionOutcome {
        CLEAN_STOP,
        PLANNED_ROLLOVER,
        UNEXPECTED_DISCONNECT
    }

    public boolean run(String[] args) {
        Options options = Options.fromArgsAndEnv(args);
        HttpClient client = buildHttpClient(options);
        List<String> wsBaseCandidates = buildWsCandidates(options);
        List<String> restBaseCandidates = buildRestCandidates(options);

        InfluxPipelineHealthReporter healthReporter = new InfluxPipelineHealthReporter(
                options.healthReportingEnabled(),
                options.influxUrl(),
                options.influxOrg(),
                options.influxHealthBucket(),
                options.influxToken());
        BinanceRestClient restClient = new BinanceRestClient(
                client,
                restBaseCandidates,
                options.timeoutSeconds());

        AtomicBoolean stopRequested = new AtomicBoolean(false);
        CountDownLatch stoppedLatch = new CountDownLatch(1);
        AtomicLong receivedCount = new AtomicLong(0);
        LatencyStats feedLagStats = new LatencyStats();
        AtomicLong intervalStartMs = new AtomicLong(System.currentTimeMillis());
        AtomicLong intervalReceivedStart = new AtomicLong(0);
        AtomicLong peakRateDeciPerSec = new AtomicLong(0);
        AtomicLong reconnectCount = new AtomicLong(0);
        AtomicLong rolloverCount = new AtomicLong(0);
        AtomicLong gapCount = new AtomicLong(0);
        ScheduledExecutorService watchdog = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "collector-stale-watchdog");
            t.setDaemon(true);
            return t;
        });

        try (KafkaAggTradePublisher publisher = new KafkaAggTradePublisher(
                options.kafkaBootstrap(), options.kafkaTopic())) {

            TradeContinuityManager continuityManager = new TradeContinuityManager(
                    restClient,
                    event -> {
                        if ("GAP".equals(event.getEventType())) {
                            gapCount.incrementAndGet();
                        }
                        healthReporter.report(event);
                    },
                    publisher::publish,
                    options.maxBackfillGapIds(),
                    options.maxBackfillDisconnectSeconds() * 1000L);

            watchdog.scheduleAtFixedRate(
                    () -> continuityManager.checkStaleFeed(
                            System.currentTimeMillis(),
                            options.staleFeedSeconds() * 1000L),
                    5,
                    5,
                    TimeUnit.SECONDS);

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
                    "Starting Binance Kafka collector (symbols={}, topic={}, bootstrap={}, maxMessages={}, "
                            + "rollover={}s, staleFeed={}s, maxBackfillGapIds={}, maxBackfillDisconnect={}s)",
                    options.symbols(),
                    options.kafkaTopic(),
                    options.kafkaBootstrap(),
                    options.maxMessages(),
                    options.rolloverSeconds(),
                    options.staleFeedSeconds(),
                    options.maxBackfillGapIds(),
                    options.maxBackfillDisconnectSeconds());

            long backoffMs = INITIAL_BACKOFF_MS;
            int candidateIdx = 0;

            try {
                while (!stopRequested.get()) {
                    String wsBase = wsBaseCandidates.get(candidateIdx % wsBaseCandidates.size());
                    URI wsUri = BinanceEndpoints.combinedAggTradeStreamUri(wsBase, options.symbols());

                    SessionOutcome outcome = streamOnce(
                            client,
                            wsUri,
                            options,
                            publisher,
                            continuityManager,
                            stopRequested,
                            receivedCount,
                            feedLagStats,
                            intervalStartMs,
                            intervalReceivedStart,
                            peakRateDeciPerSec,
                            reconnectCount,
                            rolloverCount,
                            gapCount);

                    if (outcome == SessionOutcome.CLEAN_STOP
                            || stopRequested.get()
                            || (options.maxMessages() > 0 && receivedCount.get() >= options.maxMessages())) {
                        break;
                    }

                    continuityManager.onDisconnect(System.currentTimeMillis());

                    if (outcome == SessionOutcome.PLANNED_ROLLOVER) {
                        rolloverCount.incrementAndGet();
                        LOG.info("Proactive 24h rollover reconnect starting immediately");
                        healthReporter.report(new PipelineHealthEvent(
                                "ALL",
                                "PLANNED_ROLLOVER",
                                "collector",
                                System.currentTimeMillis(),
                                null,
                                null,
                                null,
                                1L,
                                null));
                        backoffMs = INITIAL_BACKOFF_MS;
                        continue;
                    }

                    reconnectCount.incrementAndGet();
                    healthReporter.report(new PipelineHealthEvent(
                            "ALL",
                            "RECONNECT",
                            "collector",
                            System.currentTimeMillis(),
                            null,
                            null,
                            null,
                            1L,
                            null));
                    candidateIdx++;
                    LOG.warn("Stream disconnected unexpectedly; reconnecting in {} ms", backoffMs);
                    try {
                        Thread.sleep(backoffMs);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                    backoffMs = Math.min(backoffMs * 2, MAX_BACKOFF_MS);
                }
            } finally {
                watchdog.shutdownNow();
                stoppedLatch.countDown();
                try {
                    Runtime.getRuntime().removeShutdownHook(shutdownHook);
                } catch (IllegalStateException ignored) {
                    // JVM shutdown already in progress
                }
            }

            LOG.info(
                    "Collector stopping: received={}, kafkaSent={}, kafkaFailed={}, peakRatePerSec={}, "
                            + "feedLagMs=[{}], reconnects={}, rollovers={}, gaps={}",
                    receivedCount.get(),
                    publisher.getSentCount(),
                    publisher.getFailedCount(),
                    String.format(Locale.ROOT, "%.1f", peakRateDeciPerSec.get() / 10.0),
                    feedLagStats.snapshot().formatCompact(),
                    reconnectCount.get(),
                    rolloverCount.get(),
                    gapCount.get());
            return receivedCount.get() > 0 && publisher.getFailedCount() == 0;
        }
    }

    private SessionOutcome streamOnce(
            HttpClient client,
            URI wsUri,
            Options options,
            KafkaAggTradePublisher publisher,
            TradeContinuityManager continuityManager,
            AtomicBoolean stopRequested,
            AtomicLong receivedCount,
            LatencyStats feedLagStats,
            AtomicLong intervalStartMs,
            AtomicLong intervalReceivedStart,
            AtomicLong peakRateDeciPerSec,
            AtomicLong reconnectCount,
            AtomicLong rolloverCount,
            AtomicLong gapCount) {
        CompletableFuture<SessionOutcome> sessionDone = new CompletableFuture<>();
        AtomicBoolean closing = new AtomicBoolean(false);
        AtomicLong lastStatsLogMs = new AtomicLong(System.currentTimeMillis());
        long sessionStartMs = System.currentTimeMillis();
        long rolloverMs = options.rolloverSeconds() * 1000L;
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
                    continuityManager.onTrade(event);
                    long received = receivedCount.incrementAndGet();
                    long lagMs = receiveTime - event.getTradeTime();
                    feedLagStats.record(lagMs);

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
                        long elapsedMs = Math.max(1L, receiveTime - intervalStartMs.getAndSet(receiveTime));
                        long deltaTrades = received - intervalReceivedStart.getAndSet(received);
                        double ratePerSec = (deltaTrades * 1000.0) / elapsedMs;
                        long rateDeci = Math.round(ratePerSec * 10.0);
                        peakRateDeciPerSec.accumulateAndGet(rateDeci, Math::max);
                        LOG.info(
                                "Collector stats: received={}, kafkaSent={}, kafkaFailed={}, ratePerSec={}, "
                                        + "peakRatePerSec={}, feedLagMs=[{}], reconnects={}, rollovers={}, gaps={}",
                                received,
                                publisher.getSentCount(),
                                publisher.getFailedCount(),
                                String.format(Locale.ROOT, "%.1f", ratePerSec),
                                String.format(Locale.ROOT, "%.1f", peakRateDeciPerSec.get() / 10.0),
                                feedLagStats.snapshot().formatCompact(),
                                reconnectCount.get(),
                                rolloverCount.get(),
                                gapCount.get());
                    }

                    if (options.maxMessages() > 0 && received >= options.maxMessages()) {
                        if (closing.compareAndSet(false, true)) {
                            webSocket.sendClose(WebSocket.NORMAL_CLOSURE, "Reached maxMessages")
                                    .whenComplete((ws, err) -> sessionDone.complete(SessionOutcome.CLEAN_STOP));
                        }
                        return null;
                    }
                } catch (Exception e) {
                    LOG.warn("Skipping unparseable WebSocket message: {}", e.getMessage());
                }

                if (stopRequested.get()) {
                    if (closing.compareAndSet(false, true)) {
                        webSocket.sendClose(WebSocket.NORMAL_CLOSURE, "Shutdown requested")
                                .whenComplete((ws, err) -> sessionDone.complete(SessionOutcome.CLEAN_STOP));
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
                if (!sessionDone.isDone()) {
                    sessionDone.complete(stopRequested.get()
                            ? SessionOutcome.CLEAN_STOP
                            : SessionOutcome.UNEXPECTED_DISCONNECT);
                }
                return null;
            }

            @Override
            public void onError(WebSocket webSocket, Throwable error) {
                if (closing.get() || stopRequested.get()) {
                    if (!sessionDone.isDone()) {
                        sessionDone.complete(SessionOutcome.CLEAN_STOP);
                    }
                    return;
                }
                LOG.warn("WebSocket error on {}: {}", wsUri, error.toString());
                sessionDone.complete(SessionOutcome.UNEXPECTED_DISCONNECT);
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
                            .whenComplete((ws, err) -> sessionDone.complete(SessionOutcome.CLEAN_STOP));
                    break;
                }
                if (rolloverMs > 0
                        && (System.currentTimeMillis() - sessionStartMs) >= rolloverMs
                        && closing.compareAndSet(false, true)) {
                    webSocket.sendClose(WebSocket.NORMAL_CLOSURE, "Proactive 24h rollover")
                            .whenComplete((ws, err) -> sessionDone.complete(SessionOutcome.PLANNED_ROLLOVER));
                    break;
                }
                try {
                    return sessionDone.get(500, TimeUnit.MILLISECONDS);
                } catch (java.util.concurrent.TimeoutException ignored) {
                    // Poll stopRequested / rollover timer cleanly
                }
            }
            return sessionDone.get(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            LOG.warn("Failed on WebSocket session {}: {}", wsUri, e.toString());
            if (webSocket != null) {
                webSocket.abort();
            }
            return stopRequested.get() ? SessionOutcome.CLEAN_STOP : SessionOutcome.UNEXPECTED_DISCONNECT;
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

    private static List<String> buildRestCandidates(Options options) {
        if (options.restBaseUrl() != null && !options.restBaseUrl().isBlank()) {
            return List.of(options.restBaseUrl().trim());
        }
        return List.of(BinanceEndpoints.PRIMARY_REST_BASE_URL, BinanceEndpoints.VISION_REST_BASE_URL);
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
