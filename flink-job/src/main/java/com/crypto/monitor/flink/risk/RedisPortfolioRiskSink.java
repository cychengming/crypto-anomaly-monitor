package com.crypto.monitor.flink.risk;

import com.crypto.monitor.common.risk.PortfolioRiskSnapshot;
import com.crypto.monitor.common.risk.RiskControlState;
import com.crypto.monitor.flink.sink.InfluxLineBatchWriter;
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
 * Atomic Redis Lua {@link Sink} writing {@code risk:portfolio:<accountId>} and monotonically latching
 * {@code risk:control:<accountId>} (never overwriting a latched {@code REDUCE_ONLY}/{@code HALTED} state).
 */
public class RedisPortfolioRiskSink implements Sink<PortfolioRiskSnapshot> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(RedisPortfolioRiskSink.class);

    static final String LUA_UPSERT_PORTFOLIO_AND_LATCH = """
            local portfolioKey = KEYS[1]
            local controlKey = KEYS[2]
            local incomingTs = tonumber(ARGV[1])
            local storedTs = redis.call('HGET', portfolioKey, 'event_time')
            if (not storedTs) or (incomingTs >= tonumber(storedTs)) then
                redis.call('HSET', portfolioKey,
                    'cash_balance', ARGV[2],
                    'equity', ARGV[3],
                    'peak_equity', ARGV[4],
                    'realized_pnl', ARGV[5],
                    'unrealized_pnl', ARGV[6],
                    'gross_exposure', ARGV[7],
                    'net_exposure', ARGV[8],
                    'maintenance_margin', ARGV[9],
                    'margin_utilization', ARGV[10],
                    'drawdown_pct', ARGV[11],
                    'control_state', ARGV[12],
                    'positions_summary', ARGV[13],
                    'event_time', ARGV[1])
            end
            local incomingRank = tonumber(ARGV[14])
            local currentRankRaw = redis.call('HGET', controlKey, 'rank')
            local currentRank = currentRankRaw and tonumber(currentRankRaw) or 0
            if incomingRank > currentRank then
                redis.call('HSET', controlKey,
                    'control_state', ARGV[12],
                    'rank', ARGV[14],
                    'reason', 'Latched by Flink PortfolioRiskJob',
                    'updated_at', ARGV[1])
            end
            return 1
            """;

    private final String host;
    private final int port;

    public RedisPortfolioRiskSink(String host, int port) {
        this.host = InfluxLineBatchWriter.requireNonBlank(host, "redisHost");
        if (port <= 0 || port > 65535) {
            throw new IllegalArgumentException("redisPort must be between 1 and 65535");
        }
        this.port = port;
    }

    @Override
    public SinkWriter<PortfolioRiskSnapshot> createWriter(WriterInitContext context) {
        return new Writer(host, port);
    }

    private static final class Writer implements SinkWriter<PortfolioRiskSnapshot> {

        private static final int MAX_ATTEMPTS = 4;
        private static final long INITIAL_BACKOFF_MS = 200L;

        private final String host;
        private final int port;
        private Jedis jedis;
        private String scriptSha;

        private Writer(String host, int port) {
            this.host = host;
            this.port = port;
        }

        @Override
        public void write(PortfolioRiskSnapshot snap, Context context) throws IOException, InterruptedException {
            if (snap == null || snap.getAccountId() == null) {
                return;
            }
            List<String> keys = List.of(
                    "risk:portfolio:" + snap.getAccountId(),
                    "risk:control:" + snap.getAccountId());
            int rank = RiskControlState.rank(snap.getControlState());
            List<String> args = List.of(
                    Long.toString(snap.getEventTime()),
                    plain(snap.getCashBalance()),
                    plain(snap.getEquity()),
                    plain(snap.getPeakEquity()),
                    plain(snap.getRealizedPnl()),
                    plain(snap.getUnrealizedPnl()),
                    plain(snap.getGrossExposure()),
                    plain(snap.getNetExposure()),
                    plain(snap.getMaintenanceMargin()),
                    plain(snap.getMarginUtilization()),
                    plain(snap.getDrawdownPct()),
                    RiskControlState.normalize(snap.getControlState()),
                    snap.getPositionsSummary() != null ? snap.getPositionsSummary() : "",
                    Integer.toString(rank));

            long backoffMs = INITIAL_BACKOFF_MS;
            JedisException lastError = null;
            for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
                try {
                    Jedis client = ensureClient();
                    try {
                        client.evalsha(scriptSha, keys, args);
                    } catch (JedisNoScriptException noscript) {
                        scriptSha = client.scriptLoad(LUA_UPSERT_PORTFOLIO_AND_LATCH);
                        client.evalsha(scriptSha, keys, args);
                    }
                    return;
                } catch (JedisException e) {
                    lastError = e;
                    closeClient();
                    if (attempt < MAX_ATTEMPTS) {
                        LOG.warn(
                                "RedisPortfolioRiskSink attempt {}/{} failed ({}); retrying in {} ms",
                                attempt, MAX_ATTEMPTS, e.getMessage(), backoffMs);
                        Thread.sleep(backoffMs);
                        backoffMs *= 2;
                    }
                }
            }
            throw new IOException("RedisPortfolioRiskSink failed after retries", lastError);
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
                scriptSha = jedis.scriptLoad(LUA_UPSERT_PORTFOLIO_AND_LATCH);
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

        private static String plain(BigDecimal v) {
            return v != null ? v.toPlainString() : "0";
        }
    }
}
