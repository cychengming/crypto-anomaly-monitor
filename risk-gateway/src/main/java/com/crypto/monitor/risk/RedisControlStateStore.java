package com.crypto.monitor.risk;

import com.crypto.monitor.common.risk.RiskControlState;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

/**
 * Redis-backed latched control state store using atomic Lua rank monotonicity for escalations
 * and explicit overwrite on manual operator {@code /reset}.
 */
public final class RedisControlStateStore implements ControlStateStore {

    private static final String CONTROL_PREFIX = "risk:control:";
    private static final String PORTFOLIO_PREFIX = "risk:portfolio:";

    private static final String LUA_MONOTONIC_LATCH = """
            local key = KEYS[1]
            local incomingState = ARGV[1]
            local incomingRank = tonumber(ARGV[2])
            local reason = ARGV[3]
            local eventTime = ARGV[4]
            local currentRankRaw = redis.call('HGET', key, 'rank')
            local currentRank = currentRankRaw and tonumber(currentRankRaw) or 0
            if incomingRank >= currentRank then
                redis.call('HSET', key,
                    'control_state', incomingState,
                    'rank', ARGV[2],
                    'reason', reason,
                    'updated_at', eventTime)
                return 1
            end
            return 0
            """;

    private final JedisPool pool;

    public RedisControlStateStore(JedisPool pool) {
        this.pool = pool;
    }

    @Override
    public String getControlState(String accountId) {
        try (Jedis jedis = pool.getResource()) {
            String value = jedis.hget(CONTROL_PREFIX + accountId, "control_state");
            return (value == null || value.isBlank())
                    ? RiskControlState.ACTIVE
                    : RiskControlState.normalize(value);
        } catch (Exception e) {
            // Fail closed on control-plane read failure: disallow new exposure while allowing risk-reducing closes.
            return RiskControlState.REDUCE_ONLY;
        }
    }

    @Override
    public void latchControlState(String accountId, String targetState, String reason, long eventTime) {
        String normalized = RiskControlState.normalize(targetState);
        int rank = RiskControlState.rank(normalized);
        try (Jedis jedis = pool.getResource()) {
            jedis.eval(
                    LUA_MONOTONIC_LATCH,
                    List.of(CONTROL_PREFIX + accountId),
                    List.of(
                            normalized,
                            Integer.toString(rank),
                            reason != null ? reason : "",
                            Long.toString(eventTime)));
        }
    }

    @Override
    public void forceResetControlState(String accountId, String reason, String actor, long eventTime) {
        try (Jedis jedis = pool.getResource()) {
            jedis.hset(
                    CONTROL_PREFIX + accountId,
                    Map.of(
                            "control_state", RiskControlState.ACTIVE,
                            "rank", "0",
                            "reason", reason != null ? reason : "Operator manual reset",
                            "actor", actor != null ? actor : "operator",
                            "updated_at", Long.toString(eventTime)));
        }
    }

    @Override
    public Map<String, String> getPortfolioSnapshot(String accountId) {
        try (Jedis jedis = pool.getResource()) {
            Map<String, String> map = jedis.hgetAll(PORTFOLIO_PREFIX + accountId);
            return map != null ? map : Collections.emptyMap();
        } catch (Exception e) {
            return Collections.emptyMap();
        }
    }
}
