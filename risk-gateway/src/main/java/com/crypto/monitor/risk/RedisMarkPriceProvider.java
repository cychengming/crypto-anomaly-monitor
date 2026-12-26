package com.crypto.monitor.risk;

import java.math.BigDecimal;
import java.util.Map;
import java.util.Optional;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

/**
 * Reads {@code market:latest:<symbol>} from Redis and marks quotes stale if expired or beyond {@code maxMarkAgeMs}.
 */
public final class RedisMarkPriceProvider implements MarkPriceProvider, AutoCloseable {

    private final JedisPool pool;
    private final long maxMarkAgeMs;

    public RedisMarkPriceProvider(JedisPool pool, long maxMarkAgeMs) {
        this.pool = pool;
        this.maxMarkAgeMs = maxMarkAgeMs;
    }

    @Override
    public Optional<MarkQuote> getLatestMark(String symbol, long nowMs) {
        if (symbol == null || symbol.isBlank()) {
            return Optional.empty();
        }
        try (Jedis jedis = pool.getResource()) {
            Map<String, String> fields = jedis.hgetAll("market:latest:" + symbol);
            if (fields == null || fields.isEmpty()) {
                return Optional.empty();
            }
            String priceRaw = fields.get("latest_price");
            String eventTimeRaw = fields.get("event_time");
            if (priceRaw == null || eventTimeRaw == null) {
                return Optional.empty();
            }
            BigDecimal price = new BigDecimal(priceRaw);
            long eventTime = Long.parseLong(eventTimeRaw);
            boolean stale = maxMarkAgeMs > 0 && (nowMs - eventTime) > maxMarkAgeMs;
            return Optional.of(new MarkQuote(symbol, price, eventTime, stale));
        } catch (Exception e) {
            // Fail closed on Redis read error so caller blocks risk-increasing orders safely.
            return Optional.empty();
        }
    }

    @Override
    public void close() {
        // Pool lifecycle managed by RiskGatewayApplication.
    }
}
