package com.crypto.monitor.flink.sink;

import com.crypto.monitor.common.model.WindowMetric;
import java.io.IOException;
import java.math.BigDecimal;
import java.util.List;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisException;
import redis.clients.jedis.exceptions.JedisNoScriptException;

/**
 * Atomic Redis Lua {@link Sink} updating {@code market:latest:<symbol>} only when
 * {@code incoming_event_time >= stored_event_time} and refreshing key TTL.
 */
public class RedisLatestStateSink implements Sink<WindowMetric> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(RedisLatestStateSink.class);

    static final String KEY_PREFIX = "market:latest:";
    static final String LUA_UPSERT_SCRIPT = """
            local key = KEYS[1]
            local incomingTs = tonumber(ARGV[1])
            local storedTs = redis.call('HGET', key, 'event_time')
            if (not storedTs) or (incomingTs >= tonumber(storedTs)) then
                redis.call('HSET', key,
                    'latest_price', ARGV[2],
                    'price_change_1m', ARGV[3],
                    'volume_1m', ARGV[4],
                    'vwap_1m', ARGV[5],
                    'trade_count_1m', ARGV[6],
                    'event_time', ARGV[1])
                redis.call('EXPIRE', key, tonumber(ARGV[7]))
                return 1
            end
            return 0
            """;

    private final String host;
    private final int port;
    private final int ttlSeconds;

    public RedisLatestStateSink(String host, int port, int ttlSeconds) {
        this.host = InfluxLineBatchWriter.requireNonBlank(host, "redisHost");
        if (port <= 0 || port > 65535) {
            throw new IllegalArgumentException("redisPort must be between 1 and 65535");
        }
        if (ttlSeconds <= 0) {
            throw new IllegalArgumentException("ttlSeconds must be positive");
        }
        this.port = port;
        this.ttlSeconds = ttlSeconds;
    }

    public static String keyForSymbol(String symbol) {
        return KEY_PREFIX + symbol;
    }

    @Override
    public SinkWriter<WindowMetric> createWriter(WriterInitContext context) {
        return new RedisWriter(host, port, ttlSeconds);
    }

    static final class RedisWriter implements SinkWriter<WindowMetric> {

        private static final int MAX_ATTEMPTS = 4;
        private static final long INITIAL_BACKOFF_MS = 200L;

        private final String host;
        private final int port;
        private final int ttlSeconds;
        private Jedis jedis;
        private String scriptSha;

        RedisWriter(String host, int port, int ttlSeconds) {
            this.host = host;
            this.port = port;
            this.ttlSeconds = ttlSeconds;
        }

        @Override
        public void write(WindowMetric metric, Context context) throws IOException, InterruptedException {
            if (metric == null || metric.getSymbol() == null) {
                return;
            }
            List<String> keys = List.of(keyForSymbol(metric.getSymbol()));
            List<String> args = List.of(
                    Long.toString(metric.getWindowEnd()),
                    plain(metric.getLastPrice()),
                    plain(metric.getPriceChange()),
                    plain(metric.getVolume()),
                    plain(metric.getVwap()),
                    Long.toString(metric.getTradeCount()),
                    Integer.toString(ttlSeconds));

            long backoffMs = INITIAL_BACKOFF_MS;
            JedisException lastError = null;

            for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
                try {
                    Jedis client = ensureClient();
                    try {
                        client.evalsha(scriptSha, keys, args);
                    } catch (JedisNoScriptException noscript) {
                        scriptSha = client.scriptLoad(LUA_UPSERT_SCRIPT);
                        client.evalsha(scriptSha, keys, args);
                    }
                    return;
                } catch (JedisException e) {
                    lastError = e;
                    closeClient();
                    if (attempt < MAX_ATTEMPTS) {
                        LOG.warn(
                                "Redis Lua upsert attempt {}/{} failed ({}); retrying in {} ms",
                                attempt,
                                MAX_ATTEMPTS,
                                e.getMessage(),
                                backoffMs);
                        Thread.sleep(backoffMs);
                        backoffMs *= 2;
                    }
                }
            }

            throw new IOException("Redis Lua upsert failed after " + MAX_ATTEMPTS + " attempts", lastError);
        }

        @Override
        public void flush(boolean endOfInput) {
        }

        @Override
        public void close() {
            closeClient();
        }

        private Jedis ensureClient() {
            if (jedis == null || !jedis.isConnected()) {
                closeClient();
                jedis = new Jedis(host, port, 5000);
                scriptSha = jedis.scriptLoad(LUA_UPSERT_SCRIPT);
            }
            return jedis;
        }

        private void closeClient() {
            if (jedis != null) {
                try {
                    jedis.close();
                } catch (Exception ignored) {
                    // Best-effort close
                } finally {
                    jedis = null;
                    scriptSha = null;
                }
            }
        }

        private static String plain(BigDecimal value) {
            return value != null ? value.toPlainString() : "0";
        }
    }
}
