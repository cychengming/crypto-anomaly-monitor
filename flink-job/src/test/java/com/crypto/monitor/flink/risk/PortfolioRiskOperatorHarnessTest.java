package com.crypto.monitor.flink.risk;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.risk.AccountRiskLimits;
import com.crypto.monitor.common.risk.MarkPriceTick;
import com.crypto.monitor.common.risk.PortfolioRiskEvent;
import com.crypto.monitor.common.risk.PortfolioRiskSnapshot;
import com.crypto.monitor.common.risk.RiskCommandEvent;
import com.crypto.monitor.common.risk.RiskControlState;
import com.crypto.monitor.common.risk.SimulatedFillEvent;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.streaming.util.KeyedBroadcastOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.Test;

class PortfolioRiskOperatorHarnessTest {

    @Test
    void computesWeightedAvgPnlDeduplicatesExecIdsLatchesEscalationOnCrashAndResetsOnCommand() throws Exception {
        AccountRiskLimits limits = new AccountRiskLimits(
                "acct-test",
                new BigDecimal("10000.00"),
                new BigDecimal("5.0"),
                new BigDecimal("20000.00"),
                new BigDecimal("50000.00"),
                new BigDecimal("50000.00"),
                new BigDecimal("5.0"),
                new BigDecimal("0.05"),
                10,
                new BigDecimal("0.02"), // WARN at 2% drawdown
                new BigDecimal("0.04"), // REDUCE_ONLY at 4% drawdown
                new BigDecimal("0.08"), // HALTED at 8% drawdown
                new BigDecimal("0.10"));

        PortfolioRiskProcessFunction fn = new PortfolioRiskProcessFunction(
                new StaticAccountLimitsLoader(Map.of("acct-test", limits)));

        try (KeyedBroadcastOperatorTestHarness<String, PortfolioInputEvent, MarkPriceTick, PortfolioRiskSnapshot> harness =
                     ProcessFunctionTestHarnesses.forKeyedBroadcastProcessFunction(
                             fn,
                             PortfolioInputEvent::getAccountId,
                             BasicTypeInfo.STRING_TYPE_INFO,
                             PortfolioRiskProcessFunction.MARK_PRICES_DESCRIPTOR)) {
            harness.open();

            // 1. Buy 1.0 BTC @ 1000 (cash=9000, equity=10000), then Buy 1.0 BTC @ 1200 (avgEntry=1100, cash=7800, equity=10200, peak=10200)
            SimulatedFillEvent buy1 = new SimulatedFillEvent(
                    "exec-1", "ord-1", "acct-test", "BTCUSDT", "BUY",
                    new BigDecimal("1.0"), new BigDecimal("1000.00"), BigDecimal.ZERO, 1000L);
            harness.processElement(PortfolioInputEvent.fromFill(buy1), 1000L);
            // Duplicate exec-1 must be ignored idempotently!
            harness.processElement(PortfolioInputEvent.fromFill(buy1), 1500L);

            harness.processElement(PortfolioInputEvent.fromFill(new SimulatedFillEvent(
                    "exec-2", "ord-2", "acct-test", "BTCUSDT", "BUY",
                    new BigDecimal("1.0"), new BigDecimal("1200.00"), BigDecimal.ZERO, 2000L)), 2000L);

            // 2. Price crashes to 1050 -> unrealized = (1050 - 1100)*2 = -100, equity = 9900 (peak=10200, dd=2.94% >= 2% -> WARN)
            harness.processBroadcastElement(new MarkPriceTick("BTCUSDT", new BigDecimal("1050.00"), 3000L), 3000L);

            // 3. Price crashes further to 980 -> unrealized = (980 - 1100)*2 = -240, equity = 9760 (dd=4.31% >= 4% -> REDUCE_ONLY)
            harness.processBroadcastElement(new MarkPriceTick("BTCUSDT", new BigDecimal("980.00"), 4000L), 4000L);

            // 4. Price crashes sharply to 650 -> unrealized = (650 - 1100)*2 = -900, equity = 9100 (dd=10.78% >= 8% -> HALTED + CANCEL_ALL)
            harness.processBroadcastElement(new MarkPriceTick("BTCUSDT", new BigDecimal("650.00"), 5000L), 5000L);

            // 5. Price bounces back to 1100 -> controlState must remain LATCHED at HALTED!
            harness.processBroadcastElement(new MarkPriceTick("BTCUSDT", new BigDecimal("1100.00"), 6000L), 6000L);

            // 6. Explicit RESET_CONTROL command clears latch and rebases peakEquity
            harness.processElement(PortfolioInputEvent.fromCommand(new RiskCommandEvent(
                    "cmd-reset", "acct-test", RiskCommandEvent.CMD_RESET_CONTROL, RiskControlState.ACTIVE,
                    "Operator cleared", "alice", 7000L)), 7000L);

            // 7. Partial sell 1.0 BTC @ 1250 -> realizedPnL = (1250 - 1100)*1 = +150
            harness.processElement(PortfolioInputEvent.fromFill(new SimulatedFillEvent(
                    "exec-3", "ord-3", "acct-test", "BTCUSDT", "SELL",
                    new BigDecimal("1.0"), new BigDecimal("1250.00"), BigDecimal.ZERO, 8000L)), 8000L);

            List<PortfolioRiskSnapshot> snaps = harness.extractOutputValues();
            // 2 unique fills + 4 mark updates + 1 reset + 1 sell fill = 8 snapshots (duplicate exec-1 ignored)
            assertThat(snaps).hasSize(8);

            assertThat(snaps.get(2).getControlState()).isEqualTo(RiskControlState.ACTIVE); // WARN only
            assertThat(snaps.get(3).getControlState()).isEqualTo(RiskControlState.REDUCE_ONLY);
            assertThat(snaps.get(4).getControlState()).isEqualTo(RiskControlState.HALTED);
            assertThat(snaps.get(5).getControlState()).isEqualTo(RiskControlState.HALTED); // stays latched on bounce!
            assertThat(snaps.get(6).getControlState()).isEqualTo(RiskControlState.ACTIVE); // reset worked
            assertThat(snaps.get(7).getRealizedPnl()).isEqualByComparingTo("150.00");
            assertThat(snaps.get(7).getControlState()).isEqualTo(RiskControlState.ACTIVE);

            List<PortfolioRiskEvent> riskEvents = harness.getSideOutput(PortfolioRiskProcessFunction.RISK_EVENT_TAG)
                    .stream().map(r -> r.getValue()).toList();
            assertThat(riskEvents)
                    .extracting(PortfolioRiskEvent::getEventType)
                    .containsExactly("RISK_WARN", "REDUCE_ONLY_LATCHED", "KILL_SWITCH_HALT", "CONTROL_RESET");

            List<RiskCommandEvent> cancelCommands = harness.getSideOutput(PortfolioRiskProcessFunction.RISK_COMMAND_TAG)
                    .stream().map(r -> r.getValue()).toList();
            assertThat(cancelCommands).hasSize(1);
            assertThat(cancelCommands.get(0).getCommandType()).isEqualTo(RiskCommandEvent.CMD_CANCEL_ALL);
            assertThat(cancelCommands.get(0).getAccountId()).isEqualTo("acct-test");
        }
    }
}
