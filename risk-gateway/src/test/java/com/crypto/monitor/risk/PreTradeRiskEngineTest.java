package com.crypto.monitor.risk;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.risk.AccountRiskLimits;
import com.crypto.monitor.common.risk.RiskCommandEvent;
import com.crypto.monitor.common.risk.RiskControlState;
import com.crypto.monitor.common.risk.SimulatedFillEvent;
import com.crypto.monitor.common.risk.SimulatedOrderEvent;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class PreTradeRiskEngineTest {

    @Test
    void enforcesFatFingerCollarRateLimitStaleFailClosedAndReduceOnlyLifecycle() {
        InMemoryFixtures fix = new InMemoryFixtures();
        AccountRiskLimits limits = new AccountRiskLimits(
                "acct-1",
                new BigDecimal("100000"),
                new BigDecimal("2.0"),
                new BigDecimal("50000"),
                new BigDecimal("80000"),
                new BigDecimal("120000"),
                new BigDecimal("2.0"),
                new BigDecimal("0.02"),
                20,
                new BigDecimal("0.02"),
                new BigDecimal("0.05"),
                new BigDecimal("0.10"),
                new BigDecimal("0.10"));
        fix.accounts.put("acct-1", limits);
        fix.marks.put("BTCUSDT", new MarkPriceProvider.MarkQuote(
                "BTCUSDT", new BigDecimal("50000"), System.currentTimeMillis(), false));

        try (PreTradeRiskEngine engine = fix.newEngine(0)) {
            // 1. Fat-finger max_order_qty breach
            PreTradeRiskEngine.OrderDecision qtyBreach = engine.submitOrder(
                    new PreTradeRiskEngine.OrderRequest("acct-1", "BTCUSDT", "BUY", "MARKET",
                            new BigDecimal("3.0"), null, false));
            assertThat(qtyBreach.accepted()).isFalse();
            assertThat(qtyBreach.order().getRejectReason()).isEqualTo("MAX_ORDER_QTY_EXCEEDED");

            // 2. Price collar breach (LIMIT > 2% away from 50000)
            PreTradeRiskEngine.OrderDecision collarBreach = engine.submitOrder(
                    new PreTradeRiskEngine.OrderRequest("acct-1", "BTCUSDT", "BUY", "LIMIT",
                            new BigDecimal("0.5"), new BigDecimal("55000"), false));
            assertThat(collarBreach.accepted()).isFalse();
            assertThat(collarBreach.order().getRejectReason()).isEqualTo("PRICE_COLLAR_BREACH");

            // 3. Valid order -> PENDING -> FILL (Weighted Avg Cost ledger)
            PreTradeRiskEngine.OrderDecision okBuy = engine.submitOrder(
                    new PreTradeRiskEngine.OrderRequest("acct-1", "BTCUSDT", "BUY", "MARKET",
                            new BigDecimal("0.5"), null, false));
            assertThat(okBuy.accepted()).isTrue();
            assertThat(okBuy.httpStatus()).isEqualTo(201);
            Optional<SimulatedFillEvent> fill = engine.fillOrder(okBuy.order().getOrderId(), new BigDecimal("50000"));
            assertThat(fill).isPresent();
            assertThat(engine.getAccountSnapshot("acct-1").positions().get("BTCUSDT"))
                    .isEqualByComparingTo("0.5");

            // 4. Stale mark price fails closed on risk-increasing BUY, but allows risk-reducing SELL!
            fix.marks.put("BTCUSDT", new MarkPriceProvider.MarkQuote(
                    "BTCUSDT", new BigDecimal("50000"), 1_000L, true));

            PreTradeRiskEngine.OrderDecision staleBuy = engine.submitOrder(
                    new PreTradeRiskEngine.OrderRequest("acct-1", "BTCUSDT", "BUY", "MARKET",
                            new BigDecimal("0.2"), null, false));
            assertThat(staleBuy.accepted()).isFalse();
            assertThat(staleBuy.order().getRejectReason()).isEqualTo("STALE_MARK_PRICE");

            PreTradeRiskEngine.OrderDecision staleReduce = engine.submitOrder(
                    new PreTradeRiskEngine.OrderRequest("acct-1", "BTCUSDT", "SELL", "MARKET",
                            new BigDecimal("0.2"), null, false));
            assertThat(staleReduce.accepted()).isTrue();
            engine.fillOrder(staleReduce.order().getOrderId(), new BigDecimal("51000"));
            assertThat(engine.getAccountSnapshot("acct-1").realizedPnl()).isEqualByComparingTo("200");

            // 5. Latched REDUCE_ONLY rejects BUY, allows closing SELL 0.3, HALTED rejects everything until /reset
            fix.marks.put("BTCUSDT", new MarkPriceProvider.MarkQuote(
                    "BTCUSDT", new BigDecimal("51000"), System.currentTimeMillis(), false));
            fix.controlState.set(RiskControlState.REDUCE_ONLY);

            PreTradeRiskEngine.OrderDecision roBuy = engine.submitOrder(
                    new PreTradeRiskEngine.OrderRequest("acct-1", "BTCUSDT", "BUY", "MARKET",
                            new BigDecimal("0.1"), null, false));
            assertThat(roBuy.accepted()).isFalse();
            assertThat(roBuy.order().getRejectReason()).isEqualTo("REDUCE_ONLY_ACTIVE");

            fix.controlState.set(RiskControlState.HALTED);
            PreTradeRiskEngine.OrderDecision haltedClose = engine.submitOrder(
                    new PreTradeRiskEngine.OrderRequest("acct-1", "BTCUSDT", "SELL", "MARKET",
                            new BigDecimal("0.1"), null, false));
            assertThat(haltedClose.accepted()).isFalse();
            assertThat(haltedClose.order().getRejectReason()).isEqualTo("ACCOUNT_HALTED");

            // Explicit operator reset clears latch & emits RESET_CONTROL command
            engine.resetControlState("acct-1", "alice", "Verified recovery");
            assertThat(fix.controlState.get()).isEqualTo(RiskControlState.ACTIVE);
            assertThat(fix.commands).hasSize(1);
            assertThat(fix.commands.get(0).getCommandType()).isEqualTo(RiskCommandEvent.CMD_RESET_CONTROL);
        }
    }

    @Test
    void enforcesOrderRateLimitPerSecond() {
        InMemoryFixtures fix = new InMemoryFixtures();
        AccountRiskLimits limits = new AccountRiskLimits(
                "acct-rate",
                new BigDecimal("100000"),
                new BigDecimal("5.0"),
                new BigDecimal("50000"),
                new BigDecimal("150000"),
                new BigDecimal("300000"),
                new BigDecimal("3.0"),
                new BigDecimal("0.05"),
                2,
                new BigDecimal("0.02"),
                new BigDecimal("0.05"),
                new BigDecimal("0.10"),
                new BigDecimal("0.10"));
        fix.accounts.put("acct-rate", limits);
        fix.marks.put("BTCUSDT", new MarkPriceProvider.MarkQuote(
                "BTCUSDT", new BigDecimal("50000"), System.currentTimeMillis(), false));

        try (PreTradeRiskEngine engine = fix.newEngine(0)) {
            assertThat(engine.submitOrder(new PreTradeRiskEngine.OrderRequest(
                    "acct-rate", "BTCUSDT", "BUY", "MARKET", new BigDecimal("0.1"), null, false)).accepted()).isTrue();
            assertThat(engine.submitOrder(new PreTradeRiskEngine.OrderRequest(
                    "acct-rate", "BTCUSDT", "BUY", "MARKET", new BigDecimal("0.1"), null, false)).accepted()).isTrue();

            PreTradeRiskEngine.OrderDecision rateLimited = engine.submitOrder(new PreTradeRiskEngine.OrderRequest(
                    "acct-rate", "BTCUSDT", "BUY", "MARKET", new BigDecimal("0.1"), null, false));
            assertThat(rateLimited.accepted()).isFalse();
            assertThat(rateLimited.httpStatus()).isEqualTo(429);
            assertThat(rateLimited.order().getRejectReason()).isEqualTo("ORDER_RATE_LIMIT");
        }
    }

    @Test
    void inFlightReservationBlocksConcurrentRaceOvershootsAndCancelFreesCapacity() throws Exception {
        InMemoryFixtures fix = new InMemoryFixtures();
        AccountRiskLimits limits = new AccountRiskLimits(
                "acct-race",
                new BigDecimal("100000"),
                new BigDecimal("1.0"),
                new BigDecimal("30000"),
                new BigDecimal("50000"),
                new BigDecimal("50000"),
                new BigDecimal("3.0"),
                new BigDecimal("0.05"),
                100,
                new BigDecimal("0.02"),
                new BigDecimal("0.05"),
                new BigDecimal("0.10"),
                new BigDecimal("0.10"));
        fix.accounts.put("acct-race", limits);
        fix.marks.put("BTCUSDT", new MarkPriceProvider.MarkQuote(
                "BTCUSDT", new BigDecimal("50000"), System.currentTimeMillis(), false));

        try (PreTradeRiskEngine engine = fix.newEngine(0)) {
            int threads = 20;
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            CountDownLatch ready = new CountDownLatch(threads);
            CountDownLatch go = new CountDownLatch(1);
            List<Future<PreTradeRiskEngine.OrderDecision>> futures = new ArrayList<>();

            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    go.await();
                    return engine.submitOrder(new PreTradeRiskEngine.OrderRequest(
                            "acct-race", "BTCUSDT", "BUY", "MARKET",
                            new BigDecimal("0.5"), null, false));
                }));
            }
            ready.await();
            go.countDown();

            List<PreTradeRiskEngine.OrderDecision> approved = new ArrayList<>();
            for (Future<PreTradeRiskEngine.OrderDecision> f : futures) {
                PreTradeRiskEngine.OrderDecision d = f.get();
                if (d.accepted()) {
                    approved.add(d);
                }
            }
            pool.shutdownNow();

            // Each 0.5 BTC @ 50,000 = $25,000; $50,000 max limit -> strictly 2 must pass, 18 rejected!
            assertThat(approved).hasSize(2);
            assertThat(engine.getAccountSnapshot("acct-race").reservedGrossExposure())
                    .isEqualByComparingTo("50000");

            // Canceling one pending order frees $25,000 capacity immediately
            assertThat(engine.cancelOrder(approved.get(0).order().getOrderId(), "user cancel", "tester")).isTrue();
            PreTradeRiskEngine.OrderDecision afterCancel = engine.submitOrder(new PreTradeRiskEngine.OrderRequest(
                    "acct-race", "BTCUSDT", "BUY", "MARKET", new BigDecimal("0.5"), null, false));
            assertThat(afterCancel.accepted()).isTrue();
        }
    }

    private static final class InMemoryFixtures {
        final Map<String, AccountRiskLimits> accounts = new HashMap<>();
        final Map<String, MarkPriceProvider.MarkQuote> marks = new HashMap<>();
        final AtomicReference<String> controlState = new AtomicReference<>(RiskControlState.ACTIVE);
        final List<SimulatedOrderEvent> orders = Collections.synchronizedList(new ArrayList<>());
        final List<SimulatedFillEvent> fills = Collections.synchronizedList(new ArrayList<>());
        final List<RiskCommandEvent> commands = Collections.synchronizedList(new ArrayList<>());

        PreTradeRiskEngine newEngine(long autoFillDelayMs) {
            ControlStateStore controlStore = new ControlStateStore() {
                @Override
                public String getControlState(String accountId) {
                    return controlState.get();
                }

                @Override
                public void latchControlState(String accountId, String targetState, String reason, long eventTime) {
                    controlState.set(RiskControlState.max(controlState.get(), targetState));
                }

                @Override
                public void forceResetControlState(String accountId, String reason, String actor, long eventTime) {
                    controlState.set(RiskControlState.ACTIVE);
                }

                @Override
                public Map<String, String> getPortfolioSnapshot(String accountId) {
                    return Map.of();
                }
            };

            RiskAuditStore auditStore = new RiskAuditStore() {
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
            };

            RiskEventPublisher publisher = new RiskEventPublisher() {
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
            };

            return new PreTradeRiskEngine(
                    accounts,
                    (symbol, now) -> Optional.ofNullable(marks.get(symbol)),
                    controlStore,
                    auditStore,
                    publisher,
                    autoFillDelayMs);
        }
    }
}
