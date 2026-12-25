package com.crypto.monitor.collector.binance;

import java.net.URI;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

/**
 * Binance Spot public WebSocket and REST endpoints for aggregate trade ingestion.
 */
public final class BinanceEndpoints {

    public static final String PRIMARY_WS_BASE_URL = "wss://stream.binance.com:9443";
    public static final String PRIMARY_REST_BASE_URL = "https://api.binance.com";

    public static final String VISION_WS_BASE_URL = "wss://data-stream.binance.vision";
    public static final String VISION_REST_BASE_URL = "https://data-api.binance.vision";

    private BinanceEndpoints() {
    }

    public static URI aggTradeStreamUri(String wsBaseUrl, String symbol) {
        String normalizedBase = stripTrailingSlash(wsBaseUrl);
        String streamSymbol = requireNonBlank(symbol, "symbol").toLowerCase(Locale.ROOT);
        return URI.create(normalizedBase + "/ws/" + streamSymbol + "@aggTrade");
    }

    public static URI combinedAggTradeStreamUri(String wsBaseUrl, List<String> symbols) {
        if (symbols == null || symbols.isEmpty()) {
            throw new IllegalArgumentException("symbols must not be empty");
        }
        String normalizedBase = stripTrailingSlash(wsBaseUrl);
        String streams = symbols.stream()
                .map(s -> requireNonBlank(s, "symbol").toLowerCase(Locale.ROOT) + "@aggTrade")
                .collect(Collectors.joining("/"));
        return URI.create(normalizedBase + "/stream?streams=" + streams);
    }

    public static URI aggTradesRestUri(String restBaseUrl, String symbol, int limit) {
        if (limit <= 0 || limit > 1000) {
            throw new IllegalArgumentException("limit must be between 1 and 1000, got: " + limit);
        }
        String normalizedBase = stripTrailingSlash(restBaseUrl);
        String upperSymbol = requireNonBlank(symbol, "symbol").toUpperCase(Locale.ROOT);
        return URI.create(normalizedBase + "/api/v3/aggTrades?symbol=" + upperSymbol + "&limit=" + limit);
    }

    public static URI aggTradesFromIdRestUri(String restBaseUrl, String symbol, long fromId, int limit) {
        if (fromId < 0) {
            throw new IllegalArgumentException("fromId must be non-negative, got: " + fromId);
        }
        if (limit <= 0 || limit > 1000) {
            throw new IllegalArgumentException("limit must be between 1 and 1000, got: " + limit);
        }
        String normalizedBase = stripTrailingSlash(restBaseUrl);
        String upperSymbol = requireNonBlank(symbol, "symbol").toUpperCase(Locale.ROOT);
        return URI.create(
                normalizedBase + "/api/v3/aggTrades?symbol=" + upperSymbol + "&fromId=" + fromId + "&limit=" + limit);
    }

    private static String stripTrailingSlash(String baseUrl) {
        String nonBlank = requireNonBlank(baseUrl, "baseUrl");
        return nonBlank.endsWith("/") ? nonBlank.substring(0, nonBlank.length() - 1) : nonBlank;
    }

    private static String requireNonBlank(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
        return value.trim();
    }
}
