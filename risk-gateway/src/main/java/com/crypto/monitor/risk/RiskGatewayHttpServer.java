package com.crypto.monitor.risk;

import com.crypto.monitor.common.risk.SimulatedFillEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executors;

/**
 * Lightweight JDK HTTP REST server exposing Stage 6 pre-trade order submission, fill/cancel lifecycle,
 * account risk inspection, and operator kill-switch reset endpoints.
 */
public final class RiskGatewayHttpServer implements AutoCloseable {

    private final HttpServer server;
    private final PreTradeRiskEngine engine;
    private final MarkPriceProvider markPriceProvider;
    private final ControlStateStore controlStateStore;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public RiskGatewayHttpServer(
            int port,
            PreTradeRiskEngine engine,
            MarkPriceProvider markPriceProvider,
            ControlStateStore controlStateStore) throws IOException {
        this(port, engine, markPriceProvider, controlStateStore, 32);
    }

    public RiskGatewayHttpServer(
            int port,
            PreTradeRiskEngine engine,
            MarkPriceProvider markPriceProvider,
            ControlStateStore controlStateStore,
            int httpThreads) throws IOException {
        this.engine = engine;
        this.markPriceProvider = markPriceProvider;
        this.controlStateStore = controlStateStore;
        this.server = HttpServer.create(new InetSocketAddress(port), 256);
        this.server.setExecutor(Executors.newFixedThreadPool(Math.max(4, httpThreads)));

        server.createContext("/health", this::handleHealth);
        server.createContext("/api/v1/orders", this::handleOrders);
        server.createContext("/api/v1/risk/accounts/", this::handleAccounts);
        server.createContext("/api/v1/market/latest/", this::handleLatestMarket);
    }

    public void start() {
        server.start();
    }

    public int getPort() {
        return server.getAddress().getPort();
    }

    @Override
    public void close() {
        server.stop(1);
    }

    private void handleHealth(HttpExchange exchange) throws IOException {
        sendJson(exchange, 200, Map.of("status", "OK", "service", "risk-gateway"));
    }

    private void handleOrders(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendJson(exchange, 405, Map.of("error", "Method not allowed"));
            return;
        }

        try {
            if ("/api/v1/orders".equals(path)) {
                JsonNode body = readJson(exchange);
                if (body == null) {
                    sendJson(exchange, 400, Map.of("error", "Invalid JSON body"));
                    return;
                }
                PreTradeRiskEngine.OrderRequest request = new PreTradeRiskEngine.OrderRequest(
                        textOrNull(body, "accountId"),
                        textOrNull(body, "symbol"),
                        textOrNull(body, "side"),
                        textOrNull(body, "orderType"),
                        decimalOrNull(body, "quantity"),
                        decimalOrNull(body, "limitPrice"),
                        body.path("reduceOnly").asBoolean(false));
                PreTradeRiskEngine.OrderDecision decision = engine.submitOrder(request);
                sendJson(exchange, decision.httpStatus(), decision);
                return;
            }

            if (path.startsWith("/api/v1/orders/") && path.endsWith("/fill")) {
                String orderId = extractSegment(path, "/api/v1/orders/", "/fill");
                JsonNode body = readJsonOptional(exchange);
                BigDecimal overridePrice = body != null ? decimalOrNull(body, "fillPrice") : null;
                Optional<SimulatedFillEvent> fill = engine.fillOrder(orderId, overridePrice);
                if (fill.isPresent()) {
                    sendJson(exchange, 200, fill.get());
                } else {
                    sendJson(exchange, 404, Map.of("error", "Pending order not found", "orderId", orderId));
                }
                return;
            }

            if (path.startsWith("/api/v1/orders/") && path.endsWith("/cancel")) {
                String orderId = extractSegment(path, "/api/v1/orders/", "/cancel");
                boolean canceled = engine.cancelOrder(orderId, "Manual HTTP cancel", "client");
                if (canceled) {
                    sendJson(exchange, 200, Map.of("status", "CANCELED", "orderId", orderId));
                } else {
                    sendJson(exchange, 404, Map.of("error", "Pending order not found", "orderId", orderId));
                }
                return;
            }
        } catch (RiskEventPublishException ex) {
            sendJson(exchange, 503, Map.of(
                    "error", ex.getMessage(),
                    "code", "KAFKA_PUBLISH_FAILED",
                    "topic", ex.getTopic()));
            return;
        }

        sendJson(exchange, 404, Map.of("error", "Unknown orders endpoint"));
    }

    private void handleAccounts(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        String method = exchange.getRequestMethod();
        if (path.endsWith("/reset") && "POST".equalsIgnoreCase(method)) {
            String accountId = extractSegment(path, "/api/v1/risk/accounts/", "/reset");
            JsonNode body = readJsonOptional(exchange);
            String actor = body != null ? textOrNull(body, "actor") : "operator";
            String reason = body != null ? textOrNull(body, "reason") : "Manual reset";
            try {
                engine.resetControlState(accountId, actor, reason);
                sendJson(exchange, 200, Map.of(
                        "accountId", accountId,
                        "controlState", controlStateStore.getControlState(accountId)));
            } catch (RiskEventPublishException ex) {
                sendJson(exchange, 503, Map.of(
                        "error", ex.getMessage(),
                        "code", "KAFKA_PUBLISH_FAILED",
                        "topic", ex.getTopic()));
            }
            return;
        }

        if ("GET".equalsIgnoreCase(method)) {
            String accountId = path.substring("/api/v1/risk/accounts/".length());
            if (accountId.isBlank() || accountId.contains("/")) {
                sendJson(exchange, 404, Map.of("error", "Invalid account path"));
                return;
            }
            PreTradeRiskEngine.AccountSnapshot oms = engine.getAccountSnapshot(accountId);
            Map<String, String> flinkPortfolio = controlStateStore.getPortfolioSnapshot(accountId);
            Map<String, Object> response = new LinkedHashMap<>();
            response.put("oms", oms);
            response.put("flinkPortfolio", flinkPortfolio);
            sendJson(exchange, 200, response);
            return;
        }

        sendJson(exchange, 405, Map.of("error", "Method not allowed"));
    }

    private void handleLatestMarket(HttpExchange exchange) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
            sendJson(exchange, 405, Map.of("error", "Method not allowed"));
            return;
        }
        String symbol = exchange.getRequestURI().getPath()
                .substring("/api/v1/market/latest/".length())
                .trim();
        Optional<MarkPriceProvider.MarkQuote> quote = markPriceProvider.getLatestMark(symbol, System.currentTimeMillis());
        if (quote.isEmpty()) {
            sendJson(exchange, 404, Map.of("error", "No live mark price in Redis", "symbol", symbol));
            return;
        }
        sendJson(exchange, 200, quote.get());
    }

    private JsonNode readJson(HttpExchange exchange) {
        try {
            byte[] bytes = exchange.getRequestBody().readAllBytes();
            if (bytes.length == 0) {
                return null;
            }
            return objectMapper.readTree(bytes);
        } catch (Exception e) {
            return null;
        }
    }

    private JsonNode readJsonOptional(HttpExchange exchange) {
        try {
            byte[] bytes = exchange.getRequestBody().readAllBytes();
            return bytes.length == 0 ? null : objectMapper.readTree(bytes);
        } catch (Exception e) {
            return null;
        }
    }

    private void sendJson(HttpExchange exchange, int status, Object body) throws IOException {
        byte[] bytes = objectMapper.writeValueAsBytes(body);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }

    private static String extractSegment(String path, String prefix, String suffix) {
        return path.substring(prefix.length(), path.length() - suffix.length());
    }

    private static String textOrNull(JsonNode node, String field) {
        JsonNode child = node.get(field);
        return (child == null || child.isNull()) ? null : child.asText();
    }

    private static BigDecimal decimalOrNull(JsonNode node, String field) {
        JsonNode child = node.get(field);
        if (child == null || child.isNull()) {
            return null;
        }
        String raw = child.asText();
        return (raw == null || raw.isBlank()) ? null : new BigDecimal(raw);
    }
}
