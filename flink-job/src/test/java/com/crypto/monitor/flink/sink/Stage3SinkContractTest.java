package com.crypto.monitor.flink.sink;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.model.SymbolFeatureSnapshot;
import com.crypto.monitor.common.model.ThresholdAlert;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Map;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.MountableFile;
import org.testcontainers.utility.DockerImageName;
import redis.clients.jedis.Jedis;

@Testcontainers(disabledWithoutDocker = true)
class Stage3SinkContractTest {

    @Container
    static final MySQLContainer<?> MYSQL = new MySQLContainer<>(DockerImageName.parse("mysql:8.4.13"))
            .withDatabaseName("crypto_monitor")
            .withUsername("monitor")
            .withPassword("monitorpassword123")
            .withCopyFileToContainer(
                    MountableFile.forHostPath("../infra/mysql/init/01-schema.sql"),
                    "/docker-entrypoint-initdb.d/01-schema.sql");

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7.4.12-alpine"))
            .withExposedPorts(6379);

    @Test
    void mysqlAlertSinkInsertsAndIdempotentlyUpsertsLateUpdates() throws Exception {
        MySqlAlertSink sink = new MySqlAlertSink(
                MYSQL.getJdbcUrl(),
                MYSQL.getUsername(),
                MYSQL.getPassword(),
                1,
                500L);

        try (SinkWriter<ThresholdAlert> writer = sink.createWriter(null)) {
            // Initial alert
            writer.write(new ThresholdAlert(
                    "BTCUSDT",
                    "FIXED_PRICE_MOVE_1M",
                    1,
                    "WARN",
                    1735100060000L,
                    1735100000000L,
                    1735100060000L,
                    new BigDecimal("0.00610000"),
                    new BigDecimal("0.00500000"),
                    false,
                    1735100061000L,
                    false,
                    true), null);

            // Same identity (symbol, rule_name, rule_version, window_end) late update -> must update in place
            writer.write(new ThresholdAlert(
                    "BTCUSDT",
                    "FIXED_PRICE_MOVE_1M",
                    1,
                    "CRITICAL",
                    1735100060000L,
                    1735100000000L,
                    1735100060000L,
                    new BigDecimal("0.01230000"),
                    new BigDecimal("0.00500000"),
                    true,
                    1735100063000L,
                    true,
                    false), null);

            // Distinct window_end -> must insert second row
            writer.write(new ThresholdAlert(
                    "BTCUSDT",
                    "FIXED_PRICE_MOVE_1M",
                    1,
                    "WARN",
                    1735100120000L,
                    1735100060000L,
                    1735100120000L,
                    new BigDecimal("-0.00700000"),
                    new BigDecimal("0.00500000"),
                    false,
                    1735100121000L,
                    false,
                    true), null);
        }

        try (Connection conn = DriverManager.getConnection(
                MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword());
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT window_end, severity, observed_value, contains_backfilled, is_late_updated "
                             + "FROM alerts ORDER BY window_end ASC")) {

            assertThat(rs.next()).isTrue();
            assertThat(rs.getLong("window_end")).isEqualTo(1735100060000L);
            assertThat(rs.getString("severity")).isEqualTo("CRITICAL");
            assertThat(rs.getBigDecimal("observed_value")).isEqualByComparingTo("0.01230000");
            assertThat(rs.getBoolean("contains_backfilled")).isTrue();
            assertThat(rs.getBoolean("is_late_updated")).isTrue();

            assertThat(rs.next()).isTrue();
            assertThat(rs.getLong("window_end")).isEqualTo(1735100120000L);
            assertThat(rs.getBoolean("is_late_updated")).isFalse();

            assertThat(rs.next()).isFalse();
        }
    }

    @Test
    void redisLatestStateSinkEnforcesEventTimeGuardAndTtlExpiration() throws Exception {
        String host = REDIS.getHost();
        int port = REDIS.getMappedPort(6379);
        RedisLatestStateSink sink = new RedisLatestStateSink(host, port, 2);

        try (SinkWriter<SymbolFeatureSnapshot> writer = sink.createWriter(null)) {
            writer.write(snapshot("BTCUSDT", 200_000L, "50200.00", "0.01100000", null, "2.50000000"), null);
            // Older event_time must be ignored by Lua script
            writer.write(snapshot("BTCUSDT", 150_000L, "49900.00", "0.00100000", "0.00200000", "1.00000000"), null);
            // Newer event_time must overwrite and refresh TTL
            writer.write(snapshot("BTCUSDT", 210_000L, "50350.00", "0.01450000", "0.02200000", "2.75000000"), null);
        }

        try (Jedis jedis = new Jedis(host, port)) {
            String key = RedisLatestStateSink.keyForSymbol("BTCUSDT");
            Map<String, String> hash = jedis.hgetAll(key);
            assertThat(hash).containsEntry("latest_price", "50350.00");
            assertThat(hash).containsEntry("price_change_5m", "0.01450000");
            assertThat(hash).containsEntry("price_change_15m", "0.02200000");
            assertThat(hash).containsEntry("volume_baseline_mean", "2.75000000");
            assertThat(hash).containsEntry("event_time", "210000");
            assertThat(jedis.ttl(key)).isBetween(1L, 2L);

            Thread.sleep(2_300L);
            assertThat(jedis.exists(key)).isFalse();
        }
    }

    @Test
    void redisLatestStateSinkCoalescesInBatchAndPipelinesMultipleSymbols() throws Exception {
        String host = REDIS.getHost();
        int port = REDIS.getMappedPort(6379);
        RedisLatestStateSink sink = new RedisLatestStateSink(host, port, 30, 50, 60_000L);

        try (SinkWriter<SymbolFeatureSnapshot> writer = sink.createWriter(null)) {
            writer.write(snapshot("BTCUSDT", 300_000L, "51000.00", "0.01", null, "3.0"), null);
            // Coalesced in-batch stale update for BTCUSDT must not override newer eventTime=300_000
            writer.write(snapshot("BTCUSDT", 290_000L, "49000.00", "0.00", null, "1.0"), null);
            writer.write(snapshot("ETHUSDT", 310_000L, "3200.00", "0.02", "0.03", "50.0"), null);
            writer.flush(true);
        }

        try (Jedis jedis = new Jedis(host, port)) {
            assertThat(jedis.hget(RedisLatestStateSink.keyForSymbol("BTCUSDT"), "latest_price"))
                    .isEqualTo("51000.00");
            assertThat(jedis.hget(RedisLatestStateSink.keyForSymbol("ETHUSDT"), "latest_price"))
                    .isEqualTo("3200.00");
            assertThat(jedis.hget(RedisLatestStateSink.keyForSymbol("ETHUSDT"), "price_change_15m"))
                    .isEqualTo("0.03");
        }
    }

    private static SymbolFeatureSnapshot snapshot(
            String symbol,
            long eventTime,
            String lastPrice,
            String change5m,
            String change15m,
            String volumeBaselineMean) {
        return new SymbolFeatureSnapshot(
                symbol,
                eventTime,
                new BigDecimal(lastPrice),
                new BigDecimal("0.00400000"),
                change5m != null ? new BigDecimal(change5m) : null,
                change15m != null ? new BigDecimal(change15m) : null,
                new BigDecimal("4.25"),
                volumeBaselineMean != null ? new BigDecimal(volumeBaselineMean) : null,
                new BigDecimal("50000.00000000"),
                42L);
    }
}
