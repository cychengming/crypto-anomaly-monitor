package com.crypto.monitor.risk;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.risk.AccountRiskLimits;
import com.crypto.monitor.common.risk.RiskControlState;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

@Testcontainers(disabledWithoutDocker = true)
class Stage6GatewayContractTest {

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
    void mysqlAuditStoreLoadsSeededAccountsAndPersistsAuditLogAndReconciliationDrift() throws Exception {
        MySqlRiskAuditStore auditStore = new MySqlRiskAuditStore(
                MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword());

        Map<String, AccountRiskLimits> accounts = auditStore.loadAccounts();
        assertThat(accounts).containsKeys("acct-steady", "acct-noisy", "acct-aggressive");

        String host = REDIS.getHost();
        int port = REDIS.getMappedPort(6379);
        try (JedisPool pool = new JedisPool(host, port)) {
            long now = System.currentTimeMillis();
            try (Jedis jedis = pool.getResource()) {
                jedis.hset("market:latest:BTCUSDT", Map.of(
                        "latest_price", "50000.00",
                        "event_time", Long.toString(now)));
                jedis.hset("risk:portfolio:acct-steady", Map.of(
                        "gross_exposure", "9000.00"));
            }

            RedisControlStateStore controlStore = new RedisControlStateStore(pool);
            controlStore.latchControlState("acct-steady", RiskControlState.HALTED, "Drawdown breach", now);
            // Monotonic latch ignores lower-rank downgrade attempt
            controlStore.latchControlState("acct-steady", RiskControlState.REDUCE_ONLY, "Ignore downgrade", now + 1);
            assertThat(controlStore.getControlState("acct-steady")).isEqualTo(RiskControlState.HALTED);

            // Explicit reset clears latched HALTED
            controlStore.forceResetControlState("acct-steady", "Operator verified", "alice", now + 2);
            assertThat(controlStore.getControlState("acct-steady")).isEqualTo(RiskControlState.ACTIVE);

            // PositionReconciler flags drift when Flink reports $9000 gross while OMS has $0
            RedisMarkPriceProvider markProvider = new RedisMarkPriceProvider(pool, 60_000L);
            assertThat(markProvider.getLatestMark("BTCUSDT", now)).isPresent();
            assertThat(markProvider.getLatestMark("BTCUSDT", now + 120_000L).orElseThrow().stale()).isTrue();

            RiskEventPublisher noOpPublisher = new RiskEventPublisher() {
                @Override
                public void publishOrder(com.crypto.monitor.common.risk.SimulatedOrderEvent order) {
                }

                @Override
                public void publishFill(com.crypto.monitor.common.risk.SimulatedFillEvent fill) {
                }

                @Override
                public void publishCommand(com.crypto.monitor.common.risk.RiskCommandEvent command) {
                }
            };
            try (PreTradeRiskEngine engine = new PreTradeRiskEngine(
                    accounts, markProvider, controlStore, auditStore, noOpPublisher, 0)) {
                PositionReconciler reconciler = new PositionReconciler(
                        engine, controlStore, markProvider, auditStore, new BigDecimal("25.00"));
                int drifts = reconciler.reconcileAll();
                assertThat(drifts).isEqualTo(1);
            }
        }

        try (Connection conn = DriverManager.getConnection(
                MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword());
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT audit_type, account_id, decision FROM risk_audit_log WHERE decision = 'RECONCILIATION_DRIFT'")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString("account_id")).isEqualTo("acct-steady");
        }
    }
}
