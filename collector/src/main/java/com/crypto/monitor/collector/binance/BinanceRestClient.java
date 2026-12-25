package com.crypto.monitor.collector.binance;

import com.crypto.monitor.common.model.AggTradeEvent;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Fetches missing {@code @aggTrade} ranges from Binance Spot REST ({@code /api/v3/aggTrades}).
 */
public final class BinanceRestClient implements TradeContinuityManager.BackfillFetcher {

    private static final int PAGE_LIMIT = 1000;
    private static final int MAX_PAGES = 10;

    private final HttpClient httpClient;
    private final List<String> restBaseCandidates;
    private final int timeoutSeconds;
    private final BinanceAggTradeParser parser = new BinanceAggTradeParser();

    public BinanceRestClient(HttpClient httpClient, List<String> restBaseCandidates, int timeoutSeconds) {
        this.httpClient = httpClient;
        this.restBaseCandidates = List.copyOf(restBaseCandidates);
        this.timeoutSeconds = timeoutSeconds;
    }

    @Override
    public List<AggTradeEvent> fetchRange(String symbol, long fromId, long toIdInclusive) throws Exception {
        if (toIdInclusive < fromId) {
            return List.of();
        }

        List<AggTradeEvent> collected = new ArrayList<>();
        long cursor = fromId;

        for (int page = 0; page < MAX_PAGES && cursor <= toIdInclusive; page++) {
            List<AggTradeEvent> batch = fetchPageWithFallback(symbol, cursor);
            if (batch.isEmpty()) {
                break;
            }
            long maxSeen = cursor - 1;
            for (AggTradeEvent event : batch) {
                long id = event.getAggTradeId();
                if (id > maxSeen) {
                    maxSeen = id;
                }
                if (id >= fromId && id <= toIdInclusive) {
                    collected.add(event);
                }
            }
            if (maxSeen >= toIdInclusive || batch.size() < PAGE_LIMIT || maxSeen < cursor) {
                break;
            }
            cursor = maxSeen + 1;
        }

        collected.sort(Comparator.comparingLong(AggTradeEvent::getAggTradeId));
        return collected;
    }

    private List<AggTradeEvent> fetchPageWithFallback(String symbol, long fromId) throws Exception {
        Exception lastError = null;
        for (String baseUrl : restBaseCandidates) {
            URI uri = BinanceEndpoints.aggTradesFromIdRestUri(baseUrl, symbol, fromId, PAGE_LIMIT);
            HttpRequest request = HttpRequest.newBuilder(uri)
                    .timeout(Duration.ofSeconds(timeoutSeconds))
                    .GET()
                    .build();
            try {
                HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
                if (response.statusCode() == 200) {
                    return parser.parseRestResponse(response.body(), symbol, System.currentTimeMillis());
                }
                lastError = new IOException("REST backfill " + uri + " returned HTTP " + response.statusCode());
            } catch (Exception e) {
                lastError = e;
            }
        }
        throw lastError != null ? lastError : new IOException("REST backfill failed for " + symbol);
    }
}
