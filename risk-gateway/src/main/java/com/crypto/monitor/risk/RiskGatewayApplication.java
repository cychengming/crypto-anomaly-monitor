package com.crypto.monitor.risk;

import com.crypto.monitor.common.risk.AccountRiskLimits;
import java.math.BigDecimal;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

/**
 * Entry point for the Stage 6 Simulated Risk Gateway ({@code --mode=serve} or {@code --mode=simulate}).
 */
public final class RiskGatewayApplication {

    private static final Logger LOG = LoggerFactory.getLogger(RiskGatewayApplication.class);

    private RiskGatewayApplication() {
    }

    public static void main(String[] args) throws Exception {
        RiskGatewayConfig config = RiskGatewayConfig.fromArgsAndEnv(args);
        AtomicBoolean stopRequested = new AtomicBoolean(false);

        if ("simulate".equalsIgnoreCase(config.mode())) {
            Runtime.getRuntime().addShutdownHook(new Thread(() -> stopRequested.set(true), "sim-trader-shutdown"));
            new SimulatedTraderCli().run(config, stopRequested);
            return;
        }

        if (!"serve".equalsIgnoreCase(config.mode())) {
            throw new IllegalArgumentException("Unsupported --mode: " + config.mode() + " (expected serve or simulate)");
        }

        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(64);
        poolConfig.setMaxIdle(32);

        try (JedisPool jedisPool = new JedisPool(poolConfig, config.redisHost(), config.redisPort(), 5000);
             KafkaRiskEventPublisher eventPublisher = new KafkaRiskEventPublisher(
                     config.kafkaBootstrap(),
                     config.ordersTopic(),
                     config.fillsTopic(),
                     config.commandsTopic());
             AsyncBatchedRiskAuditStore auditStore = new AsyncBatchedRiskAuditStore(
                     config.mysqlUrl(),
                     config.mysqlUser(),
                     config.mysqlPassword(),
                     config.auditBatchSize(),
                     config.auditFlushIntervalMs())) {

            RedisMarkPriceProvider markProvider = new RedisMarkPriceProvider(jedisPool, config.maxMarkAgeMs());
            RedisControlStateStore controlStore = new RedisControlStateStore(jedisPool);

            Map<String, AccountRiskLimits> accounts = auditStore.loadAccounts();
            LOG.info("Loaded {} simulated risk account(s) from MySQL", accounts.size());

            OmsStateStore omsStateStore = "memory".equalsIgnoreCase(config.haStateStore())
                    ? new InMemoryOmsStateStore(accounts, markProvider, controlStore)
                    : new RedisLuaOmsStateStore(jedisPool, markProvider, config.maxMarkAgeMs(), accounts.keySet());

            try (PreTradeRiskEngine engine = new PreTradeRiskEngine(
                    accounts, controlStore, auditStore, eventPublisher, omsStateStore, config.autoFillDelayMs());
                 RiskCommandListener commandListener = new RiskCommandListener(
                         config.kafkaBootstrap(), config.commandsTopic(), engine);
                 RiskGatewayHttpServer httpServer = new RiskGatewayHttpServer(
                         config.port(), engine, markProvider, controlStore, config.httpThreads())) {

                Thread cmdThread = new Thread(commandListener, "risk-command-listener");
                cmdThread.setDaemon(true);
                cmdThread.start();

                ScheduledExecutorService reconcileExec = Executors.newSingleThreadScheduledExecutor(r -> {
                    Thread t = new Thread(r, "oms-flink-reconciler");
                    t.setDaemon(true);
                    return t;
                });
                PositionReconciler reconciler = new PositionReconciler(
                        engine, controlStore, markProvider, auditStore, new BigDecimal("25.00"));
                if (config.reconcileIntervalMs() > 0) {
                    reconcileExec.scheduleAtFixedRate(
                            () -> {
                                try {
                                    reconciler.reconcileAll();
                                } catch (Exception e) {
                                    LOG.warn("Reconciliation sweep error: {}", e.getMessage());
                                }
                            },
                            config.reconcileIntervalMs(),
                            config.reconcileIntervalMs(),
                            TimeUnit.MILLISECONDS);
                }

                httpServer.start();
                CountDownLatch shutdownLatch = new CountDownLatch(1);
                Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                    stopRequested.set(true);
                    reconcileExec.shutdownNow();
                    shutdownLatch.countDown();
                }, "risk-gateway-shutdown"));

                LOG.info(
                        "RiskGateway HTTP server listening on port {} (haStateStore={}, httpThreads={}, auditBatchSize={}, auditFlushIntervalMs={}, maxMarkAgeMs={}, autoFillDelayMs={}, reconcileIntervalMs={})",
                        httpServer.getPort(),
                        config.haStateStore(),
                        config.httpThreads(),
                        config.auditBatchSize(),
                        config.auditFlushIntervalMs(),
                        config.maxMarkAgeMs(),
                        config.autoFillDelayMs(),
                        config.reconcileIntervalMs());
                shutdownLatch.await();
                reconcileExec.shutdownNow();
            }
        }
    }
}
