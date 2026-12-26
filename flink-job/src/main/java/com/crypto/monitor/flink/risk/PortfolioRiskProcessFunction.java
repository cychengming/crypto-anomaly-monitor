package com.crypto.monitor.flink.risk;

import com.crypto.monitor.common.risk.AccountRiskLimits;
import com.crypto.monitor.common.risk.MarkPriceTick;
import com.crypto.monitor.common.risk.PortfolioRiskEvent;
import com.crypto.monitor.common.risk.PortfolioRiskSnapshot;
import com.crypto.monitor.common.risk.RiskCommandEvent;
import com.crypto.monitor.common.risk.RiskControlState;
import com.crypto.monitor.common.risk.SimulatedFillEvent;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Loop 2 Flink streaming Portfolio Risk evaluator keyed by {@code accountId}.
 * Joins idempotent {@link SimulatedFillEvent}s and {@code RESET_CONTROL} commands with broadcast
 * live {@link MarkPriceTick}s to compute Weighted Average Cost Realized PnL, Mark-to-Market Unrealized PnL,
 * margin utilization, intraday drawdown, and latched {@code WARN -> REDUCE_ONLY -> HALTED (+CANCEL_ALL)}.
 */
public class PortfolioRiskProcessFunction
        extends KeyedBroadcastProcessFunction<String, PortfolioInputEvent, MarkPriceTick, PortfolioRiskSnapshot> {

    private static final long serialVersionUID = 1L;
    private static final int SCALE = 8;

    public static final OutputTag<PortfolioRiskEvent> RISK_EVENT_TAG =
            new OutputTag<>("portfolio-risk-events", TypeInformation.of(PortfolioRiskEvent.class)) {
            };

    public static final OutputTag<RiskCommandEvent> RISK_COMMAND_TAG =
            new OutputTag<>("portfolio-risk-commands", TypeInformation.of(RiskCommandEvent.class)) {
            };

    public static final MapStateDescriptor<String, MarkPriceTick> MARK_PRICES_DESCRIPTOR =
            new MapStateDescriptor<>(
                    "mark-prices-broadcast",
                    BasicTypeInfo.STRING_TYPE_INFO,
                    TypeInformation.of(MarkPriceTick.class));

    static final ValueStateDescriptor<AccountPortfolioState> PORTFOLIO_STATE_DESCRIPTOR =
            new ValueStateDescriptor<>("account-portfolio-state", AccountPortfolioState.class);

    private final AccountLimitsLoader limitsLoader;

    private transient Map<String, AccountRiskLimits> accountLimits;
    private transient ValueState<AccountPortfolioState> portfolioState;
    private transient MapState<String, Long> seenExecIds;

    public PortfolioRiskProcessFunction(AccountLimitsLoader limitsLoader) {
        this.limitsLoader = Objects.requireNonNull(limitsLoader, "limitsLoader");
    }

    @Override
    public void open(OpenContext openContext) throws Exception {
        Map<String, AccountRiskLimits> loaded = limitsLoader.loadAccounts();
        this.accountLimits = loaded != null ? loaded : Map.of();
        this.portfolioState = getRuntimeContext().getState(PORTFOLIO_STATE_DESCRIPTOR);
        this.seenExecIds = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("seen-exec-ids", BasicTypeInfo.STRING_TYPE_INFO, BasicTypeInfo.LONG_TYPE_INFO));
    }

    @Override
    public void processElement(
            PortfolioInputEvent input,
            ReadOnlyContext ctx,
            Collector<PortfolioRiskSnapshot> out) throws Exception {
        if (input == null || input.getAccountId() == null) {
            return;
        }
        String accountId = input.getAccountId();
        AccountRiskLimits limits = limitsFor(accountId);
        AccountPortfolioState state = portfolioState.value();
        if (state == null) {
            state = new AccountPortfolioState(
                    accountId,
                    limits.getInitialEquity(),
                    BigDecimal.ZERO,
                    limits.getInitialEquity(),
                    RiskControlState.ACTIVE,
                    false,
                    new AccountPositionEntry[0]);
        }

        ReadOnlyBroadcastState<String, MarkPriceTick> marks = ctx.getBroadcastState(MARK_PRICES_DESCRIPTOR);
        if (PortfolioInputEvent.TYPE_COMMAND.equals(input.getEventType()) && input.getCommand() != null) {
            RiskCommandEvent cmd = input.getCommand();
            if (RiskCommandEvent.CMD_RESET_CONTROL.equals(cmd.getCommandType())) {
                state.setControlState(RiskControlState.ACTIVE);
                state.setWarnEmitted(false);
                PortfolioSnapshotResult eval = computeMetrics(state, limits, marks, null, null);
                // Rebase intraday peakEquity to current equity on explicit operator reset so account isn't re-halted.
                state.setPeakEquity(eval.snapshot().getEquity());
                PortfolioSnapshotResult postReset = computeMetrics(
                        state, limits, marks, null, null);
                postReset.snapshot().setEventTime(cmd.getEventTime());
                portfolioState.update(state);
                out.collect(postReset.snapshot());
                ctx.output(RISK_EVENT_TAG, new PortfolioRiskEvent(
                        accountId,
                        "CONTROL_RESET",
                        RiskControlState.ACTIVE,
                        postReset.snapshot().getDrawdownPct(),
                        postReset.snapshot().getMarginUtilization(),
                        postReset.snapshot().getEquity(),
                        cmd.getReason() != null ? cmd.getReason() : "Operator reset",
                        cmd.getEventTime()));
            }
            return;
        }

        SimulatedFillEvent fill = input.getFill();
        if (fill == null || fill.getExecId() == null) {
            return;
        }
        if (seenExecIds.contains(fill.getExecId())) {
            return;
        }
        seenExecIds.put(fill.getExecId(), fill.getEventTime());

        applyFillToState(state, fill);
        EvaluationOutcome outcome = evaluateAndLatch(
                state,
                limits,
                marks,
                fill.getSymbol(),
                fill.getFillPrice(),
                fill.getEventTime());
        portfolioState.update(state);

        out.collect(outcome.snapshot());
        for (PortfolioRiskEvent event : outcome.events()) {
            ctx.output(RISK_EVENT_TAG, event);
        }
        if (outcome.cancelAllCommand() != null) {
            ctx.output(RISK_COMMAND_TAG, outcome.cancelAllCommand());
        }
    }

    @Override
    public void processBroadcastElement(
            MarkPriceTick tick,
            Context ctx,
            Collector<PortfolioRiskSnapshot> out) throws Exception {
        if (tick == null || tick.getSymbol() == null || tick.getPrice() == null) {
            return;
        }
        BroadcastState<String, MarkPriceTick> broadcastState = ctx.getBroadcastState(MARK_PRICES_DESCRIPTOR);
        MarkPriceTick existing = broadcastState.get(tick.getSymbol());
        if (existing != null && tick.getEventTime() < existing.getEventTime()) {
            return;
        }
        broadcastState.put(tick.getSymbol(), tick);

        ctx.applyToKeyedState(PORTFOLIO_STATE_DESCRIPTOR, (accountId, valueState) -> {
            AccountPortfolioState state = valueState.value();
            if (state == null || state.getPositions() == null || state.getPositions().length == 0) {
                return;
            }
            boolean holdsSymbol = state.findPosition(tick.getSymbol()) != null;
            if (!holdsSymbol) {
                return;
            }
            AccountRiskLimits limits = limitsFor(accountId);
            EvaluationOutcome outcome = evaluateAndLatch(
                    state,
                    limits,
                    broadcastState,
                    tick.getSymbol(),
                    tick.getPrice(),
                    tick.getEventTime());
            valueState.update(state);
            out.collect(outcome.snapshot());
            for (PortfolioRiskEvent event : outcome.events()) {
                ctx.output(RISK_EVENT_TAG, event);
            }
            if (outcome.cancelAllCommand() != null) {
                ctx.output(RISK_COMMAND_TAG, outcome.cancelAllCommand());
            }
        });
    }

    private AccountRiskLimits limitsFor(String accountId) {
        return accountLimits.getOrDefault(accountId, AccountRiskLimits.defaultFor(accountId));
    }

    private static void applyFillToState(AccountPortfolioState state, SimulatedFillEvent fill) {
        BigDecimal qty = fill.getFillQuantity();
        BigDecimal price = fill.getFillPrice();
        BigDecimal fee = fill.getFee() != null ? fill.getFee() : BigDecimal.ZERO;
        BigDecimal signedDelta = "BUY".equalsIgnoreCase(fill.getSide()) ? qty : qty.negate();

        state.setCashBalance(state.getCashBalance().subtract(signedDelta.multiply(price)).subtract(fee));

        AccountPositionEntry existing = state.findPosition(fill.getSymbol());
        BigDecimal oldQty = existing != null ? existing.getQuantity() : BigDecimal.ZERO;
        BigDecimal oldAvg = existing != null ? existing.getAvgEntryPrice() : BigDecimal.ZERO;
        BigDecimal newQty = oldQty.add(signedDelta);

        if (oldQty.signum() == 0 || oldQty.signum() == signedDelta.signum()) {
            BigDecimal absOld = oldQty.abs();
            BigDecimal absAdd = signedDelta.abs();
            BigDecimal weightedAvg = oldQty.signum() == 0
                    ? price
                    : oldAvg.multiply(absOld).add(price.multiply(absAdd))
                            .divide(absOld.add(absAdd), SCALE, RoundingMode.HALF_UP);
            state.upsertPosition(new AccountPositionEntry(fill.getSymbol(), newQty, weightedAvg));
            return;
        }

        BigDecimal closedQty = oldQty.abs().min(signedDelta.abs());
        BigDecimal pnlPerUnit = oldQty.signum() > 0 ? price.subtract(oldAvg) : oldAvg.subtract(price);
        state.setRealizedPnl(state.getRealizedPnl().add(closedQty.multiply(pnlPerUnit)).subtract(fee));

        if (newQty.signum() == 0) {
            state.removePosition(fill.getSymbol());
        } else if (newQty.signum() == oldQty.signum()) {
            state.upsertPosition(new AccountPositionEntry(fill.getSymbol(), newQty, oldAvg));
        } else {
            state.upsertPosition(new AccountPositionEntry(fill.getSymbol(), newQty, price));
        }
    }

    private static EvaluationOutcome evaluateAndLatch(
            AccountPortfolioState state,
            AccountRiskLimits limits,
            ReadOnlyBroadcastState<String, MarkPriceTick> marks,
            String overrideSymbol,
            BigDecimal overridePrice,
            long eventTime) throws Exception {
        PortfolioSnapshotResult calc = computeMetrics(state, limits, marks, overrideSymbol, overridePrice);
        PortfolioRiskSnapshot snapshot = calc.snapshot();
        snapshot.setEventTime(eventTime);

        BigDecimal drawdown = snapshot.getDrawdownPct();
        BigDecimal marginUtil = snapshot.getMarginUtilization();

        String prevControl = RiskControlState.normalize(state.getControlState());
        String nextControl = prevControl;
        List<PortfolioRiskEvent> events = new ArrayList<>();
        RiskCommandEvent cancelAll = null;

        boolean hitHalt = drawdown.compareTo(limits.getHaltDrawdownPct()) >= 0
                || marginUtil.compareTo(BigDecimal.ONE) >= 0;
        boolean hitReduceOnly = drawdown.compareTo(limits.getReduceOnlyDrawdownPct()) >= 0
                || marginUtil.compareTo(new BigDecimal("0.90")) >= 0;
        boolean hitWarn = drawdown.compareTo(limits.getWarnDrawdownPct()) >= 0
                || marginUtil.compareTo(new BigDecimal("0.70")) >= 0;

        if (hitHalt && RiskControlState.rank(RiskControlState.HALTED) > RiskControlState.rank(prevControl)) {
            nextControl = RiskControlState.HALTED;
            String reason = "Breached halt threshold (drawdown=" + drawdown + ", marginUtil=" + marginUtil + ")";
            events.add(new PortfolioRiskEvent(
                    state.getAccountId(),
                    "KILL_SWITCH_HALT",
                    RiskControlState.HALTED,
                    drawdown,
                    marginUtil,
                    snapshot.getEquity(),
                    reason,
                    eventTime));
            cancelAll = new RiskCommandEvent(
                    "cmd-" + UUID.randomUUID().toString().substring(0, 8),
                    state.getAccountId(),
                    RiskCommandEvent.CMD_CANCEL_ALL,
                    RiskControlState.HALTED,
                    reason,
                    "flink-portfolio-risk",
                    eventTime);
        } else if (hitReduceOnly
                && RiskControlState.rank(RiskControlState.REDUCE_ONLY) > RiskControlState.rank(prevControl)) {
            nextControl = RiskControlState.REDUCE_ONLY;
            String reason = "Breached reduce-only threshold (drawdown=" + drawdown + ", marginUtil=" + marginUtil + ")";
            events.add(new PortfolioRiskEvent(
                    state.getAccountId(),
                    "REDUCE_ONLY_LATCHED",
                    RiskControlState.REDUCE_ONLY,
                    drawdown,
                    marginUtil,
                    snapshot.getEquity(),
                    reason,
                    eventTime));
        } else if (hitWarn && !state.isWarnEmitted() && RiskControlState.ACTIVE.equals(prevControl)) {
            state.setWarnEmitted(true);
            String reason = "Approaching risk budget (drawdown=" + drawdown + ", marginUtil=" + marginUtil + ")";
            events.add(new PortfolioRiskEvent(
                    state.getAccountId(),
                    "RISK_WARN",
                    prevControl,
                    drawdown,
                    marginUtil,
                    snapshot.getEquity(),
                    reason,
                    eventTime));
        }

        // Strict monotonic latch: never downgrade without explicit RESET_CONTROL
        state.setControlState(RiskControlState.max(prevControl, nextControl));
        snapshot.setControlState(state.getControlState());
        return new EvaluationOutcome(snapshot, events, cancelAll);
    }

    private static PortfolioSnapshotResult computeMetrics(
            AccountPortfolioState state,
            AccountRiskLimits limits,
            ReadOnlyBroadcastState<String, MarkPriceTick> marks,
            String overrideSymbol,
            BigDecimal overridePrice) throws Exception {
        BigDecimal positionMarketValue = BigDecimal.ZERO;
        BigDecimal unrealizedPnl = BigDecimal.ZERO;
        BigDecimal grossExposure = BigDecimal.ZERO;
        BigDecimal netExposure = BigDecimal.ZERO;
        StringBuilder summary = new StringBuilder();

        AccountPositionEntry[] entries = state.getPositions() != null
                ? Arrays.copyOf(state.getPositions(), state.getPositions().length)
                : new AccountPositionEntry[0];
        Arrays.sort(entries, Comparator.comparing(AccountPositionEntry::getSymbol));

        for (AccountPositionEntry pos : entries) {
            if (pos == null || pos.getQuantity() == null || pos.getQuantity().signum() == 0) {
                continue;
            }
            BigDecimal markPrice = null;
            if (overrideSymbol != null && overrideSymbol.equals(pos.getSymbol()) && overridePrice != null) {
                markPrice = overridePrice;
            }
            if (markPrice == null && marks != null) {
                MarkPriceTick tick = marks.get(pos.getSymbol());
                if (tick != null && tick.getPrice() != null) {
                    markPrice = tick.getPrice();
                }
            }
            if (markPrice == null) {
                markPrice = pos.getAvgEntryPrice();
            }

            BigDecimal signedNotional = pos.getQuantity().multiply(markPrice);
            BigDecimal absNotional = signedNotional.abs();
            positionMarketValue = positionMarketValue.add(signedNotional);
            grossExposure = grossExposure.add(absNotional);
            netExposure = netExposure.add(signedNotional);
            unrealizedPnl = unrealizedPnl.add(
                    markPrice.subtract(pos.getAvgEntryPrice()).multiply(pos.getQuantity()));

            if (!summary.isEmpty()) {
                summary.append(',');
            }
            summary.append(pos.getSymbol()).append(':').append(pos.getQuantity().stripTrailingZeros().toPlainString());
        }

        BigDecimal equity = state.getCashBalance().add(positionMarketValue);
        BigDecimal peakEquity = state.getPeakEquity() != null ? state.getPeakEquity().max(equity) : equity;
        state.setPeakEquity(peakEquity);

        BigDecimal drawdownPct = peakEquity.signum() > 0 && peakEquity.compareTo(equity) > 0
                ? peakEquity.subtract(equity).divide(peakEquity, SCALE, RoundingMode.HALF_UP)
                : BigDecimal.ZERO;

        BigDecimal maintenanceMargin = grossExposure.multiply(limits.getMaintenanceMarginRate())
                .setScale(SCALE, RoundingMode.HALF_UP);
        BigDecimal marginUtilization;
        if (maintenanceMargin.signum() == 0) {
            marginUtilization = BigDecimal.ZERO;
        } else if (equity.signum() <= 0) {
            marginUtilization = new BigDecimal("9.99999999");
        } else {
            marginUtilization = maintenanceMargin.divide(equity, SCALE, RoundingMode.HALF_UP);
        }

        PortfolioRiskSnapshot snapshot = new PortfolioRiskSnapshot(
                state.getAccountId(),
                0L,
                state.getCashBalance().setScale(SCALE, RoundingMode.HALF_UP),
                equity.setScale(SCALE, RoundingMode.HALF_UP),
                peakEquity.setScale(SCALE, RoundingMode.HALF_UP),
                state.getRealizedPnl().setScale(SCALE, RoundingMode.HALF_UP),
                unrealizedPnl.setScale(SCALE, RoundingMode.HALF_UP),
                grossExposure.setScale(SCALE, RoundingMode.HALF_UP),
                netExposure.setScale(SCALE, RoundingMode.HALF_UP),
                maintenanceMargin,
                marginUtilization,
                drawdownPct,
                RiskControlState.normalize(state.getControlState()),
                summary.toString());

        return new PortfolioSnapshotResult(snapshot);
    }

    private record PortfolioSnapshotResult(PortfolioRiskSnapshot snapshot) {
    }

    private record EvaluationOutcome(
            PortfolioRiskSnapshot snapshot,
            List<PortfolioRiskEvent> events,
            RiskCommandEvent cancelAllCommand) {
    }
}
