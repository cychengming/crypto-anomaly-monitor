package com.crypto.monitor.flink.sink;

import com.crypto.monitor.common.model.SymbolFeatureSnapshot;
import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Pipeline;
import redis.clients.jedis.exceptions.JedisException;
import redis.clients.jedis.exceptions.JedisNoScriptException;

/**
 * Pipelined atomic Redis Lua {@link Sink} updating {@code market:latest:<symbol>} only when
 * {@code incoming_event_time >= stored_event_time} and refreshing key TTL.
 * Batches and coalesces per-symbol snapshots between flushes to avoid per-record RTT stalls.
 */
public class RedisLatestStateSink implements Sink<SymbolFeatureSnapshot> {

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
                if ARGV[8] ~= '' then
                    redis.call('HSET', key, 'price_change_5m', ARGV[8])
                else
                    redis.call('HDEL', key, 'price_change_5m')
                end
                if ARGV[9] ~= '' then
                    redis.call('HSET', key, 'price_change_15m', ARGV[9])
                else
                    redis.call('HDEL', key, 'price_change_15m')
                end
                if ARGV[10] ~= '' then
                    redis.call('HSET', key, 'volume_baseline_mean', ARGV[10])
                else
                    redis.call('HDEL', key, 'volume_baseline_mean')
                end
                if ARGV[11] ~= '' then
                    redis.call('HSET', key, 'ml_anomaly_score', ARGV[11])
                else
                    redis.call('HDEL', key, 'ml_anomaly_score')
                end
                if ARGV[12] ~= '' then
                    redis.call('HSET', key, 'ml_model_version', ARGV[12])
                else
                    redis.call('HDEL', key, 'ml_model_version')
                end
                if ARGV[13] ~= '' then
                    redis.call('HSET', key, 'ml_regime', ARGV[13])
                else
                    redis.call('HDEL', key, 'ml_regime')
                end
                if ARGV[14] ~= '' then
                    redis.call('HSET', key, 'ml_regime_reason', ARGV[14])
                else
                    redis.call('HDEL', key, 'ml_regime_reason')
                end
                if ARGV[15] ~= '' then
                    redis.call('HSET', key, 'ml_regime_updated_at', ARGV[15])
                else
                    redis.call('HDEL', key, 'ml_regime_updated_at')
                end
                redis.call('EXPIRE', key, tonumber(ARGV[7]))
                return 1
            end
            return 0
            """;

    private final String host;
    private final int port;
    private final int ttlSeconds;
    private final int batchSize;
    private final long flushIntervalMs;

    public RedisLatestStateSink(String host, int port, int ttlSeconds) {
        this(host, port, ttlSeconds, 1, 0L);
    }

    public RedisLatestStateSink(
            String host,
            int port,
            int ttlSeconds,
            int batchSize,
            long flushIntervalMs) {
        this.host = InfluxLineBatchWriter.requireNonBlank(host, "redisHost");
        if (port <= 0 || port > 65535) {
            throw new IllegalArgumentException("redisPort must be between 1 and 65535");
        }
        if (ttlSeconds <= 0) {
            throw new IllegalArgumentException("ttlSeconds must be positive");
        }
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive");
        }
        if (flushIntervalMs < 0) {
            throw new IllegalArgumentException("flushIntervalMs must be non-negative");
        }
        this.port = port;
        this.ttlSeconds = ttlSeconds;
        this.batchSize = batchSize;
        this.flushIntervalMs = flushIntervalMs;
    }

    public static String keyForSymbol(String symbol) {
        return KEY_PREFIX + symbol;
    }

    @Override
    public SinkWriter<SymbolFeatureSnapshot> createWriter(WriterInitContext context) {
        return new RedisWriter(host, port, ttlSeconds, batchSize, flushIntervalMs);
    }

    static final class RedisWriter implements SinkWriter<SymbolFeatureSnapshot> {

        private static final int MAX_ATTEMPTS = 4;
        private static final long INITIAL_BACKOFF_MS = 200L;

        private final String host;
        private final int port;
        private final int ttlSeconds;
        private final int batchSize;
        private final long flushIntervalMs;
        private final Map<String, SymbolFeatureSnapshot> pendingBySymbol = new LinkedHashMap<>();
        private long lastFlushMs = System.currentTimeMillis();
        private Jedis jedis;
        private String scriptSha;

        RedisWriter(String host, int port, int ttlSeconds, int batchSize, long flushIntervalMs) {
            this.host = host;
            this.port = port;
            this.ttlSeconds = ttlSeconds;
            this.batchSize = batchSize;
            this.flushIntervalMs = flushIntervalMs;
        }

        @Override
        public void write(SymbolFeatureSnapshot snapshot, Context context) throws IOException, InterruptedException {
            if (snapshot == null || snapshot.getSymbol() == null) {
                return;
            }
            pendingBySymbol.merge(
                    snapshot.getSymbol(),
                    snapshot,
                    (existing, incoming) -> incoming.getEventTime() >= existing.getEventTime() ? incoming : existing);

            long now = System.currentTimeMillis();
            if (pendingBySymbol.size() >= batchSize || (now - lastFlushMs) >= flushIntervalMs) {
                flushBuffer();
            }
        }

        @Override
        public void flush(boolean endOfInput) throws IOException, InterruptedException {
            flushBuffer();
        }

        @Override
        public void close() throws IOException, InterruptedException {
            try {
                flushBuffer();
            } finally {
                closeClient();
            }
        }

        private void flushBuffer() throws IOException, InterruptedException {
            if (pendingBySymbol.isEmpty()) {
                return;
            }
            List<SymbolFeatureSnapshot> batch = new ArrayList<>(pendingBySymbol.values());
            long backoffMs = INITIAL_BACKOFF_MS;
            JedisException lastError = null;

            for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
                try {
                    Jedis client = ensureClient();
                    try {
                        executePipelinedBatch(client, batch);
                    } catch (JedisNoScriptException noscript) {
                        scriptSha = client.scriptLoad(LUA_UPSERT_SCRIPT);
                        executePipelinedBatch(client, batch);
                    }
                    pendingBySymbol.clear();
                    lastFlushMs = System.currentTimeMillis();
                    return;
                } catch (JedisException e) {
                    lastError = e;
                    closeClient();
                    if (attempt < MAX_ATTEMPTS) {
                        LOG.warn(
                                "Redis pipelined batch attempt {}/{} (size={}) failed ({}); retrying in {} ms",
                                attempt,
                                MAX_ATTEMPTS,
                                batch.size(),
                                e.getMessage(),
                                backoffMs);
                        Thread.sleep(backoffMs);
                        backoffMs *= 2;
                    }
                }
            }

            throw new IOException("Redis pipelined Lua upsert failed after " + MAX_ATTEMPTS + " attempts", lastError);
        }

        private void executePipelinedBatch(Jedis client, List<SymbolFeatureSnapshot> batch) {
            if (batch.size() == 1) {
                SymbolFeatureSnapshot s = batch.get(0);
                client.evalsha(scriptSha, List.of(keyForSymbol(s.getSymbol())), argsFor(s));
                return;
            }

            Pipeline pipeline = client.pipelined();
            for (SymbolFeatureSnapshot s : batch) {
                pipeline.evalsha(scriptSha, List.of(keyForSymbol(s.getSymbol())), argsFor(s));
            }
            List<Object> results = pipeline.syncAndReturnAll();
            for (Object result : results) {
                if (result instanceof JedisNoScriptException noscript) {
                    throw noscript;
                }
                if (result instanceof Throwable error) {
                    String msg = error.getMessage();
                    if (msg != null && msg.contains("NOSCRIPT")) {
                        throw new JedisNoScriptException(msg, error);
                    }
                    throw new JedisException(error);
                }
            }
        }

        private List<String> argsFor(SymbolFeatureSnapshot snapshot) {
            return List.of(
                    Long.toString(snapshot.getEventTime()),
                    plainOrZero(snapshot.getLatestPrice()),
                    plainOrZero(snapshot.getPriceChange1m()),
                    plainOrZero(snapshot.getVolume1m()),
                    plainOrZero(snapshot.getVwap1m()),
                    Long.toString(snapshot.getTradeCount1m()),
                    Integer.toString(ttlSeconds),
                    plainOrEmpty(snapshot.getPriceChange5m()),
                    plainOrEmpty(snapshot.getPriceChange15m()),
                    plainOrEmpty(snapshot.getVolumeBaselineMean()),
                    plainOrEmpty(snapshot.getMlAnomalyScore()),
                    stringOrEmpty(snapshot.getMlModelVersion()),
                    stringOrEmpty(snapshot.getMlRegime()),
                    stringOrEmpty(snapshot.getMlRegimeReason()),
                    snapshot.getMlRegimeUpdatedAt() > 0L ? Long.toString(snapshot.getMlRegimeUpdatedAt()) : "");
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

        private static String plainOrZero(BigDecimal value) {
            return value != null ? value.toPlainString() : "0";
        }

        private static String plainOrEmpty(BigDecimal value) {
            return value != null ? value.toPlainString() : "";
        }

        private static String stringOrEmpty(String value) {
            return value != null ? value : "";
        }
    }
}
