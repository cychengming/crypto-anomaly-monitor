package com.crypto.monitor.collector.binance;

import com.crypto.monitor.common.model.AggTradeEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Parses Binance Spot {@code @aggTrade} WebSocket messages and {@code /api/v3/aggTrades} REST responses.
 */
public final class BinanceAggTradeParser {

    private final ObjectMapper objectMapper;

    public BinanceAggTradeParser() {
        this(new ObjectMapper());
    }

    public BinanceAggTradeParser(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    /**
     * Parses a single-stream or combined-stream Binance WebSocket {@code @aggTrade} JSON payload.
     */
    public AggTradeEvent parseWebSocketMessage(String json, long collectorReceiveTime) {
        JsonNode root = readTree(json);
        JsonNode payload = root.has("data") && root.get("data").isObject() ? root.get("data") : root;

        String eventType = requiredText(payload, "e");
        if (!"aggTrade".equals(eventType)) {
            throw new IllegalArgumentException("Expected event type 'aggTrade', got: " + eventType);
        }

        String symbol = requiredText(payload, "s").toUpperCase(Locale.ROOT);
        long aggTradeId = requiredLong(payload, "a");
        BigDecimal price = requiredDecimal(payload, "p");
        BigDecimal quantity = requiredDecimal(payload, "q");
        long tradeTime = requiredLong(payload, "T");
        boolean buyerIsMaker = requiredBoolean(payload, "m");

        return new AggTradeEvent(
                symbol,
                aggTradeId,
                price,
                quantity,
                tradeTime,
                buyerIsMaker,
                false,
                collectorReceiveTime);
    }

    /**
     * Parses a JSON array returned by {@code GET /api/v3/aggTrades}.
     */
    public List<AggTradeEvent> parseRestResponse(String json, String symbol, long collectorReceiveTime) {
        if (symbol == null || symbol.isBlank()) {
            throw new IllegalArgumentException("symbol must not be blank");
        }
        String normalizedSymbol = symbol.trim().toUpperCase(Locale.ROOT);

        JsonNode root = readTree(json);
        if (!root.isArray()) {
            throw new IllegalArgumentException("Expected JSON array from /api/v3/aggTrades");
        }

        List<AggTradeEvent> events = new ArrayList<>(root.size());
        for (JsonNode item : root) {
            if (!item.isObject()) {
                throw new IllegalArgumentException("Expected JSON object element in /api/v3/aggTrades array");
            }
            long aggTradeId = requiredLong(item, "a");
            BigDecimal price = requiredDecimal(item, "p");
            BigDecimal quantity = requiredDecimal(item, "q");
            long tradeTime = requiredLong(item, "T");
            boolean buyerIsMaker = requiredBoolean(item, "m");

            events.add(new AggTradeEvent(
                    normalizedSymbol,
                    aggTradeId,
                    price,
                    quantity,
                    tradeTime,
                    buyerIsMaker,
                    true,
                    collectorReceiveTime));
        }
        return events;
    }

    private JsonNode readTree(String json) {
        if (json == null || json.isBlank()) {
            throw new IllegalArgumentException("JSON payload must not be blank");
        }
        try {
            return objectMapper.readTree(json);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Malformed Binance JSON payload", e);
        }
    }

    private static String requiredText(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || value.isNull() || !value.isTextual() || value.asText().isBlank()) {
            throw new IllegalArgumentException("Missing or blank text field '" + field + "'");
        }
        return value.asText();
    }

    private static long requiredLong(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || !value.isIntegralNumber()) {
            throw new IllegalArgumentException("Missing or non-integral field '" + field + "'");
        }
        return value.asLong();
    }

    private static boolean requiredBoolean(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || !value.isBoolean()) {
            throw new IllegalArgumentException("Missing or non-boolean field '" + field + "'");
        }
        return value.asBoolean();
    }

    private static BigDecimal requiredDecimal(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || value.isNull()) {
            throw new IllegalArgumentException("Missing decimal field '" + field + "'");
        }
        String text = value.isTextual() ? value.asText() : value.isNumber() ? value.decimalValue().toPlainString() : "";
        if (text.isBlank()) {
            throw new IllegalArgumentException("Blank decimal field '" + field + "'");
        }
        try {
            return new BigDecimal(text);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid decimal field '" + field + "': " + text, e);
        }
    }
}
