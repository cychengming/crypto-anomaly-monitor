package com.crypto.monitor.flink.risk;

import com.crypto.monitor.common.model.AggTradeEvent;
import com.crypto.monitor.common.risk.MarkPriceTick;
import com.crypto.monitor.common.risk.PortfolioRiskEvent;
import com.crypto.monitor.common.risk.PortfolioRiskSnapshot;
import com.crypto.monitor.common.risk.RiskCommandEvent;
import com.crypto.monitor.common.risk.SimulatedFillEvent;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;

/**
 * Reusable Flink topology builder for Loop 2 Simulated Portfolio Risk:
 * throttled live {@link AggTradeEvent} mark prices broadcast to account-keyed
 * {@link SimulatedFillEvent} and {@code RESET_CONTROL} streams.
 */
public final class PortfolioRiskPipeline {

    private PortfolioRiskPipeline() {
    }

    public record Outputs(
            DataStream<PortfolioRiskSnapshot> snapshots,
            DataStream<PortfolioRiskEvent> riskEvents,
            DataStream<RiskCommandEvent> cancelCommands) {
    }

    public static Outputs build(
            DataStream<AggTradeEvent> marketTrades,
            DataStream<SimulatedFillEvent> fills,
            DataStream<RiskCommandEvent> controlCommands,
            long markThrottleMs,
            AccountLimitsLoader limitsLoader) {
        DataStream<MarkPriceTick> markTicks = marketTrades
                .filter(t -> t != null && t.getSymbol() != null && t.getPrice() != null)
                .name("filter-mark-trades")
                .keyBy(AggTradeEvent::getSymbol)
                .process(new MarkPriceThrottleFunction(markThrottleMs))
                .name("throttle-mark-prices");

        BroadcastStream<MarkPriceTick> broadcastMarks =
                markTicks.broadcast(PortfolioRiskProcessFunction.MARK_PRICES_DESCRIPTOR);

        DataStream<PortfolioInputEvent> fillInputs = fills
                .filter(f -> f != null && f.getAccountId() != null)
                .map(PortfolioInputEvent::fromFill)
                .returns(PortfolioInputEvent.class)
                .name("map-fills-to-portfolio-input");

        // Filter to RESET_CONTROL only so Flink's own CANCEL_ALL output never loops back into state.
        DataStream<PortfolioInputEvent> resetInputs = controlCommands
                .filter(c -> c != null
                        && c.getAccountId() != null
                        && RiskCommandEvent.CMD_RESET_CONTROL.equals(c.getCommandType()))
                .map(PortfolioInputEvent::fromCommand)
                .returns(PortfolioInputEvent.class)
                .name("map-reset-commands-to-portfolio-input");

        SingleOutputStreamOperator<PortfolioRiskSnapshot> snapshots = fillInputs
                .union(resetInputs)
                .keyBy(PortfolioInputEvent::getAccountId)
                .connect(broadcastMarks)
                .process(new PortfolioRiskProcessFunction(limitsLoader))
                .name("portfolio-risk-evaluator");

        DataStream<PortfolioRiskEvent> riskEvents =
                snapshots.getSideOutput(PortfolioRiskProcessFunction.RISK_EVENT_TAG);
        DataStream<RiskCommandEvent> cancelCommands =
                snapshots.getSideOutput(PortfolioRiskProcessFunction.RISK_COMMAND_TAG);

        return new Outputs(snapshots, riskEvents, cancelCommands);
    }
}
