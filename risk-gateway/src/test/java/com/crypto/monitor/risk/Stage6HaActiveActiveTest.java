package com.crypto.monitor.risk;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.risk.AccountRiskLimits;
import com.crypto.monitor.common.risk.RiskCommandEvent;
import com.crypto.monitor.common.risk.RiskControlState;
import com.crypto.monitor.common.risk.SimulatedFillEvent;
import com.crypto.monitor.common.risk.SimulatedOrderEvent;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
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
class Stage6HaActiveActiveTest {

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
    void activeActiveRedisLuaGatewaysPreventRaceOvershootsDoubleFillsAndRestartDrift() throws Exception {
        AccountRiskLimits haLimits = new AccountRiskLimits(
                "acct-ha-race",
                new BigDecimal("100000"),
                new BigDecimal("2.0"),
                new BigDecimal("30000"),
                new BigDecimal("50000"),
                new BigDecimal("50000"),
                new BigDecimal("2.0"),
                new BigDecimal("0.02"),
                100,
                new BigDecimal("0.02"),
                new BigDecimal("0.05"),
                new BigDecimal("0.10"),
                new BigDecimal("0.10"));
        Map<String, AccountRiskLimits> accounts = Map.of("acct-ha-race", haLimits, "acct-ha-failover", haLimits);

        try (JedisPool pool = new JedisPool(REDIS.getHost(), REDIS.getMappedPort(6379))) {
            long now = System.currentTimeMillis();
            try (Jedis jedis = pool.getResource()) {
                jedis.flushAll();
                jedis.hset("market:latest:BTCUSDT", Map.of(
                        "latest_price", "50000.00",
                        "event_time", Long.toString(now)));
            }

            RedisMarkPriceProvider markProvider = new RedisMarkPriceProvider(pool, 60_000L);
            RedisControlStateStore controlStore = new RedisControlStateStore(pool);
            NoOpAuditStore auditStore = new NoOpAuditStore(accounts);
            CapturingPublisher publisher = new CapturingPublisher();

            RedisLuaOmsStateStore storeA = new RedisLuaOmsStateStore(pool, markProvider, 60_000L, accounts.keySet());
            RedisLuaOmsStateStore storeB = new RedisLuaOmsStateStore(pool, markProvider, 60_000L, accounts.keySet());

            PreTradeRiskEngine gatewayA = new PreTradeRiskEngine(
                    accounts, controlStore, auditStore, publisher, storeA, 0);
            PreTradeRiskEngine gatewayB = new PreTradeRiskEngine(
                    accounts, controlStore, auditStore, publisher, storeB, 0);

            // 1. Multi-instance concurrency: 20 threads split across gatewayA and gatewayB.
            // Max gross notional = 50,000 -> at 0.5 BTC ($25,000 each), at most 2 orders can pass combined.
            int threads = 20;
            ExecutorService executor = Executors.newFixedThreadPool(threads);
            CountDownLatch ready = new CountDownLatch(threads);
            CountDownLatch start = new CountDownLatch(1);
            List<Future<PreTradeRiskEngine.OrderDecision>> futures = new ArrayList<>();

            for (int i = 0; i < threads; i++) {
                PreTradeRiskEngine targetGateway = (i % 2 == 0) ? gatewayA : gatewayB;
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    start.await();
                    return targetGateway.submitOrder(new PreTradeRiskEngine.OrderRequest(
                            "acct-ha-race", "BTCUSDT", "BUY", "MARKET",
                            new BigDecimal("0.5"), null, false));
                }));
            }
            ready.await();
            start.countDown();

            int acceptedCount = 0;
            for (Future<PreTradeRiskEngine.OrderDecision> f : futures) {
                if (f.get().accepted()) {
                    acceptedCount++;
                }
            }
            executor.shutdownNow();
            assertThat(acceptedCount).isEqualTo(2);

            // 2. Pod crash / failover & zero double-fill:
            // Submit on gatewayA, close gatewayA (simulating pod death), fill exact orderId on gatewayB.
            PreTradeRiskEngine.OrderDecision crossPodOrder = gatewayA.submitOrder(
                    new PreTradeRiskEngine.OrderRequest(
                            "acct-ha-failover", "BTCUSDT", "BUY", "MARKET",
                            new BigDecimal("0.4"), null, false));
            assertThat(crossPodOrder.accepted()).isTrue();
            String orderId = crossPodOrder.order().getOrderId();
            gatewayA.close();

            Optional<SimulatedFillEvent> fillFromB = gatewayB.fillOrder(orderId, new BigDecimal("50000"));
            assertThat(fillFromB).isPresent();
            // Second fill attempt (replay or duplicate worker) must return empty — zero double-fill!
            assertThat(gatewayB.fillOrder(orderId, new BigDecimal("50000"))).isEmpty();

            // Fresh pod gatewayC boots up and sees surviving Redis ledger state with zero restart drift.
            RedisLuaOmsStateStore storeC = new RedisLuaOmsStateStore(pool, markProvider, 60_000L, Set.of());
            try (PreTradeRiskEngine gatewayC = new PreTradeRiskEngine(
                    accounts, controlStore, auditStore, publisher, storeC, 0)) {
                PreTradeRiskEngine.AccountSnapshot snapC = gatewayC.getAccountSnapshot("acct-ha-failover");
                assertThat(snapC.positions().get("BTCUSDT")).isEqualByComparingTo("0.4");
                assertThat(snapC.cashBalance()).isEqualByComparingTo("80000");

                // 3. Cross-pod CANCEL_ALL & latched HALTED
                PreTradeRiskEngine.OrderDecision pendingOnB = gatewayB.submitOrder(
                        new PreTradeRiskEngine.OrderRequest(
                                "acct-ha-failover", "BTCUSDT", "BUY", "MARKET",
                                new BigDecimal("0.2"), null, false));
                assertThat(pendingOnB.accepted()).isTrue();

                controlStore.latchControlState("acct-ha-failover", RiskControlState.HALTED, "Drawdown breach", now);
                int canceledOnC = gatewayC.cancelAllPendingOrders("acct-ha-failover", "Kill switch", "flink");
                assertThat(canceledOnC).isEqualTo(1);
                assertThat(gatewayB.getAccountSnapshot("acct-ha-failover").pendingOrders()).isEmpty();

                PreTradeRiskEngine.OrderDecision blockedOnC = gatewayC.submitOrder(
                        new PreTradeRiskEngine.OrderRequest(
                                "acct-ha-failover", "BTCUSDT", "BUY", "MARKET",
                                new BigDecimal("0.1"), null, false));
                assertThat(blockedOnC.accepted()).isFalse();
                assertThat(blockedOnC.httpStatus()).isEqualTo(423);
                assertThat(blockedOnC.order().getRejectReason()).isEqualTo("ACCOUNT_HALTED");
            }
            gatewayB.close();
        }
    }

    @Test
    void asyncBatchedAuditStorePersistsConcurrentEntriesWithoutBlockingOrDropping() throws Exception {
        try (AsyncBatchedRiskAuditStore asyncStore = new AsyncBatchedRiskAuditStore(
                MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword(), 50, 20L)) {
            int total = 250;
            long now = System.currentTimeMillis();
            for (int i = 0; i < total; i++) {
                asyncStore.appendAudit(
                        "HA_BATCH_TEST",
                        "acct-steady",
                        "ord-batch-" + i,
                        "BTCUSDT",
                        "BUY",
                        new BigDecimal("0.1"),
                        new BigDecimal("50000.00"),
                        "APPROVED",
                        "OK",
                        "ha-test",
                        now + i);
            }
            asyncStore.flushNow();
            assertThat(asyncStore.getDroppedCount()).isZero();
            assertThat(asyncStore.getPersistedCount()).isEqualTo(total);
        }

        try (Connection conn = DriverManager.getConnection(
                MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword());
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT COUNT(*) AS cnt FROM risk_audit_log WHERE audit_type = 'HA_BATCH_TEST'")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getInt("cnt")).isEqualTo(250);
        }
    }

    private static final class NoOpAuditStore implements RiskAuditStore {
        private final Map<String, AccountRiskLimits> accounts;

        private NoOpAuditStore(Map<String, AccountRiskLimits> accounts) {
            this.accounts = accounts;
        }

        @Override
        public Map<String, AccountRiskLimits> loadAccounts() {
            return accounts;
        }

        @Override
        public void appendAudit(
                String auditType, String accountId, String orderId, String symbol, String side,
                BigDecimal quantity, BigDecimal markPrice, String decision, String reason,
                String actor, long eventTime) {
        }
    }

    private static final class CapturingPublisher implements RiskEventPublisher {
        private final List<SimulatedOrderEvent> orders = new CopyOnWriteArrayList<>();
        private final List<SimulatedFillEvent> fills = new CopyOnWriteArrayList<>();
        private final List<RiskCommandEvent> commands = new CopyOnWriteArrayList<>();

        @Override
        public void publishOrder(SimulatedOrderEvent order) {
            orders.add(order);
        }

        @Override
        public void publishFill(SimulatedFillEvent fill) {
            fills.add(fill);
        }

        @Override
        public void publishCommand(RiskCommandEvent command) {
            commands.add(command);
        }
    }
}
