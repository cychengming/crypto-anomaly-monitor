package com.crypto.monitor.flink.pipeline;

import com.crypto.monitor.common.model.AggTradeEvent;
import com.crypto.monitor.common.model.MlAnomalyScoreEvent;
import com.crypto.monitor.common.model.PipelineHealthEvent;
import com.crypto.monitor.common.model.RuleDefinition;
import com.crypto.monitor.common.model.SymbolFeatureSnapshot;
import com.crypto.monitor.common.model.SymbolRegimeTransitionEvent;
import com.crypto.monitor.common.model.ThresholdAlert;
import com.crypto.monitor.common.model.WindowMetric;
import com.crypto.monitor.flink.alert.AlertSuppressionProcessFunction;
import com.crypto.monitor.flink.config.JobConfig;
import com.crypto.monitor.flink.dedup.AggTradeDeduplicationFunction;
import com.crypto.monitor.flink.metrics.ThroughputAndSkewMonitor;
import com.crypto.monitor.flink.ml.OnnxAnomalyScoringFunction;
import com.crypto.monitor.flink.rules.AdaptiveRuleEvaluationFunction;
import com.crypto.monitor.flink.rules.RuleSnapshotLoader;
import com.crypto.monitor.flink.rules.StaticRuleSnapshotLoader;
import com.crypto.monitor.flink.window.TradeWindowAggregateFunction;
import com.crypto.monitor.flink.window.WindowMetricProcessFunction;
import java.math.BigDecimal;
import java.time.Duration;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Reusable Flink topology builder:
 * sliding 1m/10s event-time windows, bounded {@code allowedLateness}, late-event side output,
 * minute-boundary baseline + 5m/15m feature snapshots, dynamic broadcast rule evaluation, and
 * event-time repeat suppression.
 */
public final class CryptoAnomalyPipeline {

    public static final OutputTag<AggTradeEvent> LATE_TRADES_TAG =
            new OutputTag<>("late-agg-trades", TypeInformation.of(AggTradeEvent.class)) {
            };

    private CryptoAnomalyPipeline() {
    }

    public record PipelineOutputs(
            DataStream<WindowMetric> windowMetrics,
            DataStream<SymbolFeatureSnapshot> featureSnapshots,
            DataStream<AggTradeEvent> lateTrades,
            DataStream<PipelineHealthEvent> lateHealthEvents,
            DataStream<ThresholdAlert> alerts,
            DataStream<MlAnomalyScoreEvent> mlAnomalyScores,
            DataStream<SymbolRegimeTransitionEvent> mlRegimeTransitions) {
    }

    public static void configureCheckpointing(Configuration flinkConfig, JobConfig jobConfig) {
        flinkConfig.set(PipelineOptions.GENERIC_TYPES, false);

        if (jobConfig.checkpointIntervalMs() > 0) {
            flinkConfig.set(
                    CheckpointingOptions.CHECKPOINTING_INTERVAL,
                    Duration.ofMillis(jobConfig.checkpointIntervalMs()));
            flinkConfig.set(
                    CheckpointingOptions.CHECKPOINTING_CONSISTENCY_MODE,
                    CheckpointingMode.AT_LEAST_ONCE);
            flinkConfig.set(
                    CheckpointingOptions.CHECKPOINTS_DIRECTORY,
                    jobConfig.checkpointDir());
            flinkConfig.set(
                    CheckpointingOptions.MIN_PAUSE_BETWEEN_CHECKPOINTS,
                    Duration.ofMillis(jobConfig.checkpointMinPauseMs()));
            flinkConfig.set(
                    CheckpointingOptions.CHECKPOINTING_TIMEOUT,
                    Duration.ofMillis(jobConfig.checkpointTimeoutMs()));
            flinkConfig.set(
                    CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                    ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
            flinkConfig.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
            flinkConfig.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 3);
            flinkConfig.set(
                    RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY,
                    Duration.ofSeconds(5));
        }
    }

    public static PipelineOutputs build(
            DataStream<AggTradeEvent> trades,
            Duration allowedLateness,
            BigDecimal priceChangeThreshold) {
        return build(trades, allowedLateness, priceChangeThreshold, Duration.ZERO);
    }

    public static PipelineOutputs build(
            DataStream<AggTradeEvent> trades,
            Duration allowedLateness,
            BigDecimal priceChangeThreshold,
            Duration alertCooldown) {
        DataStream<RuleDefinition> emptyRules = emptyRuleStream(trades);
        return build(
                trades,
                emptyRules,
                allowedLateness,
                alertCooldown,
                5,
                60,
                StaticRuleSnapshotLoader.fixedMoveOnly(priceChangeThreshold, alertCooldown.toMillis()),
                1);
    }

    public static PipelineOutputs build(
            DataStream<AggTradeEvent> trades,
            DataStream<RuleDefinition> ruleChanges,
            Duration allowedLateness,
            Duration alertCooldown,
            int baselineWarmupMinutes,
            int baselineHistoryMinutes,
            RuleSnapshotLoader fallbackLoader,
            Integer pinnedRuleVersion) {
        return build(
                trades,
                ruleChanges,
                allowedLateness,
                alertCooldown,
                baselineWarmupMinutes,
                baselineHistoryMinutes,
                fallbackLoader,
                pinnedRuleVersion,
                false,
                "",
                null,
                null);
    }

    public static PipelineOutputs build(
            DataStream<AggTradeEvent> trades,
            DataStream<RuleDefinition> ruleChanges,
            Duration allowedLateness,
            Duration alertCooldown,
            int baselineWarmupMinutes,
            int baselineHistoryMinutes,
            RuleSnapshotLoader fallbackLoader,
            Integer pinnedRuleVersion,
            boolean onnxEnabled,
            String onnxModelPath,
            Double onnxWarnThreshold,
            Double onnxCriticalThreshold) {
        return build(
                trades,
                ruleChanges,
                allowedLateness,
                alertCooldown,
                baselineWarmupMinutes,
                baselineHistoryMinutes,
                fallbackLoader,
                pinnedRuleVersion,
                onnxEnabled,
                onnxModelPath,
                onnxWarnThreshold,
                onnxCriticalThreshold,
                120_000L);
    }

    public static PipelineOutputs build(
            DataStream<AggTradeEvent> trades,
            DataStream<RuleDefinition> ruleChanges,
            Duration allowedLateness,
            Duration alertCooldown,
            int baselineWarmupMinutes,
            int baselineHistoryMinutes,
            RuleSnapshotLoader fallbackLoader,
            Integer pinnedRuleVersion,
            boolean onnxEnabled,
            String onnxModelPath,
            Double onnxWarnThreshold,
            Double onnxCriticalThreshold,
            long mlRegimeCooldownMs) {
        SingleOutputStreamOperator<WindowMetric> windowMetrics = trades
                .filter(event -> event != null && event.getSymbol() != null)
                .name("filter-valid-trades")
                .map(new ThroughputAndSkewMonitor())
                .name("throughput-and-skew-monitor")
                .keyBy(AggTradeEvent::getSymbol)
                .process(new AggTradeDeduplicationFunction())
                .name("dedup-agg-trades")
                .keyBy(AggTradeEvent::getSymbol)
                .window(SlidingEventTimeWindows.of(Duration.ofMinutes(1), Duration.ofSeconds(10)))
                .allowedLateness(allowedLateness)
                .sideOutputLateData(LATE_TRADES_TAG)
                .aggregate(new TradeWindowAggregateFunction(), new WindowMetricProcessFunction())
                .name("sliding-1m-10s-window");

        DataStream<AggTradeEvent> lateTrades = windowMetrics.getSideOutput(LATE_TRADES_TAG);

        DataStream<PipelineHealthEvent> lateHealthEvents = lateTrades
                .map(trade -> PipelineHealthEvent.lateEvent(
                        trade.getSymbol(),
                        "flink-job",
                        trade.getTradeTime(),
                        1L,
                        Math.max(0L, trade.getCollectorReceiveTime() - trade.getTradeTime())))
                .returns(PipelineHealthEvent.class)
                .name("late-trade-health-mapper");

        BroadcastStream<RuleDefinition> broadcastRules = ruleChanges
                .broadcast(AdaptiveRuleEvaluationFunction.RULES_BROADCAST_DESCRIPTOR);

        SingleOutputStreamOperator<ThresholdAlert> evaluatedAlerts = windowMetrics
                .keyBy(WindowMetric::getSymbol)
                .connect(broadcastRules)
                .process(new AdaptiveRuleEvaluationFunction(
                        fallbackLoader,
                        baselineWarmupMinutes,
                        baselineHistoryMinutes,
                        pinnedRuleVersion))
                .name("adaptive-rule-evaluation");

        DataStream<SymbolFeatureSnapshot> rawFeatureSnapshots =
                evaluatedAlerts.getSideOutput(AdaptiveRuleEvaluationFunction.FEATURE_SNAPSHOT_TAG);

        SingleOutputStreamOperator<MlAnomalyScoreEvent> mlAnomalyScores = rawFeatureSnapshots
                .keyBy(SymbolFeatureSnapshot::getSymbol)
                .process(new OnnxAnomalyScoringFunction(
                        onnxEnabled,
                        onnxModelPath,
                        onnxWarnThreshold,
                        onnxCriticalThreshold,
                        alertCooldown.toMillis(),
                        mlRegimeCooldownMs))
                .name("onnx-isolation-forest-scoring");

        DataStream<SymbolFeatureSnapshot> featureSnapshots =
                mlAnomalyScores.getSideOutput(OnnxAnomalyScoringFunction.ENRICHED_SNAPSHOT_TAG);
        DataStream<ThresholdAlert> mlAlerts =
                mlAnomalyScores.getSideOutput(OnnxAnomalyScoringFunction.ML_ALERT_TAG);
        DataStream<SymbolRegimeTransitionEvent> mlRegimeTransitions =
                mlAnomalyScores.getSideOutput(OnnxAnomalyScoringFunction.ML_REGIME_TRANSITION_TAG);

        DataStream<ThresholdAlert> alerts = evaluatedAlerts
                .union(mlAlerts)
                .keyBy(alert -> alert.getSymbol() + ":" + alert.getRuleName())
                .process(new AlertSuppressionProcessFunction(alertCooldown.toMillis()))
                .name("event-time-alert-suppression");

        return new PipelineOutputs(
                windowMetrics,
                featureSnapshots,
                lateTrades,
                lateHealthEvents,
                alerts,
                mlAnomalyScores,
                mlRegimeTransitions);
    }

    public static DataStream<RuleDefinition> emptyRuleStream(DataStream<AggTradeEvent> trades) {
        return trades
                .flatMap(new NoOpRuleEmitter())
                .returns(RuleDefinition.class)
                .name("no-op-rule-stream");
    }

    private static final class NoOpRuleEmitter implements FlatMapFunction<AggTradeEvent, RuleDefinition> {

        private static final long serialVersionUID = 1L;

        @Override
        public void flatMap(AggTradeEvent value, Collector<RuleDefinition> out) {
            // Intentionally emits nothing for static/pinned rule execution.
        }
    }
}
