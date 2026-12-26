package com.crypto.monitor.risk;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * External simulated trader CLI ({@code --mode=simulate}) sending live HTTP order traffic to
 * {@code risk-gateway} for {@code acct-steady}, {@code acct-noisy}, and {@code acct-aggressive}.
 */
public final class SimulatedTraderCli {

    private static final Logger LOG = LoggerFactory.getLogger(SimulatedTraderCli.class);
    private static final List<String> SYMBOLS = List.of("BTCUSDT", "ETHUSDT", "SOLUSDT");

    private final HttpClient httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    private final ObjectMapper objectMapper = new ObjectMapper();

    public void run(RiskGatewayConfig config, AtomicBoolean stopRequested) throws InterruptedException {
        LOG.info(
                "Starting SimulatedTraderCli (gatewayUrl={}, intervalMs={}, scenario={})",
                config.gatewayUrl(),
                config.simIntervalMs(),
                config.simScenario());

        int tick = 0;
        while (!stopRequested.get()) {
            tick++;
            try {
                runTick(config, tick);
            } catch (Exception e) {
                LOG.warn("Simulated trader tick {} failed: {}", tick, e.getMessage());
            }

            long remaining = config.simIntervalMs();
            while (remaining > 0 && !stopRequested.get()) {
                long sleep = Math.min(remaining, 250L);
                Thread.sleep(sleep);
                remaining -= sleep;
            }
        }
    }

    private void runTick(RiskGatewayConfig config, int tick) throws Exception {
        String symbol = SYMBOLS.get(tick % SYMBOLS.size());
        BigDecimal mark = fetchMarkPrice(config.gatewayUrl(), symbol);
        if (mark == null || mark.signum() <= 0) {
            LOG.info("Waiting for live mark price in Redis for {}...", symbol);
            return;
        }

        // 1. acct-steady: small valid orders building live positions and flipping sides
        String steadySide = (tick % 4 == 0) ? "SELL" : "BUY";
        BigDecimal steadyQty = new BigDecimal("2500.00").divide(mark, 4, RoundingMode.DOWN);
        postOrder(config.gatewayUrl(), "acct-steady", symbol, steadySide, "MARKET", steadyQty, null, false);

        // 2. acct-noisy: periodic fat-finger / price-collar errors to test pre-trade rejections & audit log
        if (tick % 3 == 0) {
            BigDecimal badLimit = mark.multiply(new BigDecimal("1.15")).setScale(2, RoundingMode.HALF_UP);
            postOrder(config.gatewayUrl(), "acct-noisy", symbol, "BUY", "LIMIT",
                    new BigDecimal("0.05"), badLimit, false);
        } else if (tick % 5 == 0) {
            BigDecimal fatFingerQty = new BigDecimal("40000.00").divide(mark, 4, RoundingMode.DOWN);
            postOrder(config.gatewayUrl(), "acct-noisy", symbol, "BUY", "MARKET", fatFingerQty, null, false);
        } else {
            BigDecimal normalQty = new BigDecimal("1000.00").divide(mark, 4, RoundingMode.DOWN);
            postOrder(config.gatewayUrl(), "acct-noisy", symbol, "BUY", "MARKET", normalQty, null, false);
        }

        // 3. acct-aggressive: larger orders approaching leverage/exposure caps (and optional breach scenario)
        BigDecimal aggNotional = "breach".equalsIgnoreCase(config.simScenario())
                ? new BigDecimal("20000.00")
                : new BigDecimal("6000.00");
        BigDecimal aggQty = aggNotional.divide(mark, 4, RoundingMode.DOWN);
        String aggSide = (tick % 6 == 0) ? "SELL" : "BUY";
        postOrder(config.gatewayUrl(), "acct-aggressive", symbol, aggSide, "MARKET", aggQty, null, false);
    }

    private BigDecimal fetchMarkPrice(String baseUrl, String symbol) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/api/v1/market/latest/" + symbol))
                .timeout(Duration.ofSeconds(3))
                .GET()
                .build();
        HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() != 200) {
            return null;
        }
        JsonNode root = objectMapper.readTree(resp.body());
        JsonNode priceNode = root.get("price");
        return priceNode != null ? new BigDecimal(priceNode.asText()) : null;
    }

    private void postOrder(
            String baseUrl,
            String accountId,
            String symbol,
            String side,
            String orderType,
            BigDecimal quantity,
            BigDecimal limitPrice,
            boolean reduceOnly) throws Exception {
        if (quantity.signum() <= 0) {
            return;
        }
        Map<String, Object> body = Map.of(
                "accountId", accountId,
                "symbol", symbol,
                "side", side,
                "orderType", orderType,
                "quantity", quantity,
                "limitPrice", limitPrice != null ? limitPrice : "",
                "reduceOnly", reduceOnly);
        Map<String, Object> cleanBody = new java.util.LinkedHashMap<>(body);
        if (limitPrice == null) {
            cleanBody.remove("limitPrice");
        }
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/api/v1/orders"))
                .timeout(Duration.ofSeconds(3))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(objectMapper.writeValueAsString(cleanBody)))
                .build();
        HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
        JsonNode resNode = objectMapper.readTree(resp.body());
        boolean accepted = resNode.path("accepted").asBoolean(false);
        String reason = resNode.path("order").path("rejectReason").asText("OK");
        LOG.info(
                "Sim order: account={} symbol={} side={} type={} qty={} -> http={} accepted={} reason={}",
                accountId, symbol, side, orderType, quantity, resp.statusCode(), accepted, reason);
    }
}
