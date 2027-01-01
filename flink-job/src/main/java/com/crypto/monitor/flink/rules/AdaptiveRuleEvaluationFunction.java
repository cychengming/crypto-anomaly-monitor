package com.crypto.monitor.flink.rules;

import com.crypto.monitor.common.model.RuleDefinition;
import com.crypto.monitor.common.model.SymbolFeatureSnapshot;
import com.crypto.monitor.common.model.ThresholdAlert;
import com.crypto.monitor.common.model.WindowMetric;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Evaluates Stage 1-4 anomaly rules per symbol using non-overlapping minute-boundary {@code MapState}
 * baselines, dynamic {@code BroadcastState} rule hot-swaps with {@code open()} fallback, and combined
 * severity escalation ({@code WARN} -> {@code CRITICAL}).
 */
public class AdaptiveRuleEvaluationFunction
        extends KeyedBroadcastProcessFunction<String, WindowMetric, RuleDefinition, ThresholdAlert> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(AdaptiveRuleEvaluationFunction.class);
    private static final long ONE_MINUTE_MS = 60_000L;
    private static final long SKEW_LOG_INTERVAL_MS = 10_000L;
    private static final int FEATURE_SCALE = 8;

    public static final OutputTag<SymbolFeatureSnapshot> FEATURE_SNAPSHOT_TAG =
            new OutputTag<>("symbol-feature-snapshots", TypeInformation.of(SymbolFeatureSnapshot.class)) {
            };

    public static final MapStateDescriptor<String, RuleDefinition> RULES_BROADCAST_DESCRIPTOR =
            new MapStateDescriptor<>(
                    "rules-broadcast-state",
                    BasicTypeInfo.STRING_TYPE_INFO,
                    TypeInformation.of(RuleDefinition.class));

    private final RuleSnapshotLoader fallbackLoader;
    private final int baselineWarmupMinutes;
    private final int baselineHistoryMinutes;
    private final Integer pinnedRuleVersion;

    private transient MapState<Long, MinuteSummary> minuteSummaries;
    private transient Map<String, RuleDefinition> fallbackRules;
    private transient int subtaskIndex;
    private transient long evaluatedWindows;
    private transient long evaluatedTrades;
    private transient long lastSkewLogMs;
    private transient Map<String, Long> symbolEvaluatedTrades;

    public AdaptiveRuleEvaluationFunction(
            RuleSnapshotLoader fallbackLoader,
            int baselineWarmupMinutes,
            int baselineHistoryMinutes,
            Integer pinnedRuleVersion) {
        this.fallbackLoader = Objects.requireNonNull(fallbackLoader, "fallbackLoader");
        if (baselineWarmupMinutes < 1) {
            throw new IllegalArgumentException("baselineWarmupMinutes must be >= 1");
        }
        if (baselineHistoryMinutes < 15) {
            throw new IllegalArgumentException("baselineHistoryMinutes must be >= 15");
        }
        this.baselineWarmupMinutes = baselineWarmupMinutes;
        this.baselineHistoryMinutes = baselineHistoryMinutes;
        this.pinnedRuleVersion = pinnedRuleVersion;
    }

    @Override
    public void open(OpenContext openContext) throws Exception {
        this.subtaskIndex = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
        this.minuteSummaries = getRuntimeContext().getMapState(
                new MapStateDescriptor<>(
                        "minute-boundary-summaries",
                        BasicTypeInfo.LONG_TYPE_INFO,
                        TypeInformation.of(MinuteSummary.class)));
        Map<String, RuleDefinition> loaded = fallbackLoader.loadInitialRules();
        this.fallbackRules = loaded == null ? new HashMap<>() : new HashMap<>(loaded);
        this.evaluatedWindows = 0L;
        this.evaluatedTrades = 0L;
        this.lastSkewLogMs = System.currentTimeMillis();
        this.symbolEvaluatedTrades = new HashMap<>();
    }

    @Override
    public void close() {
        if (evaluatedWindows > 0) {
            logKeyedSkew(true);
        }
    }

    @Override
    public void processBroadcastElement(
            RuleDefinition incoming,
            Context ctx,
            Collector<ThresholdAlert> out) throws Exception {
        if (pinnedRuleVersion != null || incoming == null || incoming.getRuleKey() == null) {
            return;
        }
        BroadcastState<String, RuleDefinition> broadcastState = ctx.getBroadcastState(RULES_BROADCAST_DESCRIPTOR);
        RuleDefinition existing = broadcastState.get(incoming.getRuleKey());
        if (existing == null || incoming.getRuleVersion() >= existing.getRuleVersion()) {
            broadcastState.put(incoming.getRuleKey(), incoming);
        }
    }

    @Override
    public void processElement(
            WindowMetric metric,
            ReadOnlyContext ctx,
            Collector<ThresholdAlert> out) throws Exception {
        if (metric == null || metric.getSymbol() == null) {
            return;
        }

        evaluatedWindows++;
        evaluatedTrades += metric.getTradeCount();
        symbolEvaluatedTrades.merge(metric.getSymbol(), metric.getTradeCount(), Long::sum);
        long nowWallMs = System.currentTimeMillis();
        if (nowWallMs - lastSkewLogMs >= SKEW_LOG_INTERVAL_MS) {
            logKeyedSkew(false);
            lastSkewLogMs = nowWallMs;
        }

        long windowEnd = metric.getWindowEnd();

        // Update non-overlapping 1m baseline state ONLY at minute boundaries (idempotent on late updates).
        if (windowEnd % ONE_MINUTE_MS == 0L && metric.getLastPrice() != null) {
            minuteSummaries.put(
                    windowEnd,
                    new MinuteSummary(
                            windowEnd,
                            metric.getLastPrice(),
                            metric.getVolume(),
                            metric.getVwap(),
                            metric.getTradeCount()));

            long retentionCutoff = windowEnd - (long) baselineHistoryMinutes * ONE_MINUTE_MS;
            List<Long> expiredKeys = new ArrayList<>();
            for (Long key : minuteSummaries.keys()) {
                if (key < retentionCutoff) {
                    expiredKeys.add(key);
                }
            }
            for (Long expiredKey : expiredKeys) {
                minuteSummaries.remove(expiredKey);
            }
        }

        List<MinuteSummary> priorMinutes = new ArrayList<>();
        for (MinuteSummary summary : minuteSummaries.values()) {
            if (summary != null && summary.getWindowEnd() < windowEnd) {
                priorMinutes.add(summary);
            }
        }
        priorMinutes.sort(Comparator.comparingLong(MinuteSummary::getWindowEnd));

        BigDecimal volumeBaselineMean = computeVolumeBaselineMean(priorMinutes);
        BigDecimal tradeCountBaselineMean = computeTradeCountBaselineMean(priorMinutes);
        BigDecimal returnZScore = computeReturnZScore(metric, priorMinutes);
        BigDecimal priceChange5m = computeMultiMinuteChange(metric, 5);
        BigDecimal priceChange15m = computeMultiMinuteChange(metric, 15);
        BigDecimal highLowSpread = computeHighLowSpread(metric);

        SymbolFeatureSnapshot snapshot = new SymbolFeatureSnapshot(
                metric.getSymbol(),
                windowEnd,
                metric.getLastPrice(),
                metric.getPriceChange(),
                priceChange5m,
                priceChange15m,
                metric.getVolume(),
                volumeBaselineMean,
                metric.getVwap(),
                metric.getTradeCount());
        snapshot.setWindowStart(metric.getWindowStart());
        snapshot.setContainsBackfilled(metric.isContainsBackfilled());
        snapshot.setHighLowSpread(highLowSpread);
        snapshot.setTradeCountBaselineMean(tradeCountBaselineMean);
        ctx.output(FEATURE_SNAPSHOT_TAG, snapshot);

        ReadOnlyBroadcastState<String, RuleDefinition> broadcastState =
                ctx.getBroadcastState(RULES_BROADCAST_DESCRIPTOR);

        RuleDefinition fixedMoveRule = resolveRule(metric.getSymbol(), RuleDefinition.FIXED_PRICE_MOVE_1M, broadcastState);
        RuleDefinition volumeSurgeRule = resolveRule(metric.getSymbol(), RuleDefinition.VOLUME_SURGE_1M, broadcastState);
        RuleDefinition returnZScoreRule = resolveRule(metric.getSymbol(), RuleDefinition.RETURN_ZSCORE_1M, broadcastState);
        RuleDefinition vwapDeviationRule = resolveRule(metric.getSymbol(), RuleDefinition.VWAP_DEVIATION_1M, broadcastState);

        List<CandidateAlert> priceAnomalies = new ArrayList<>();
        CandidateAlert fixedTrigger = evaluateFixedPriceMove(metric, fixedMoveRule);
        if (fixedTrigger != null) {
            priceAnomalies.add(fixedTrigger);
        }
        CandidateAlert zScoreTrigger = evaluateReturnZScore(metric, returnZScore, returnZScoreRule);
        if (zScoreTrigger != null) {
            priceAnomalies.add(zScoreTrigger);
        }
        CandidateAlert vwapTrigger = evaluateVwapDeviation(metric, vwapDeviationRule);
        if (vwapTrigger != null) {
            priceAnomalies.add(vwapTrigger);
        }

        CandidateAlert volumeTrigger = evaluateVolumeSurge(metric, volumeBaselineMean, volumeSurgeRule);

        String severity = (!priceAnomalies.isEmpty() && volumeTrigger != null) ? "CRITICAL" : "WARN";
        long detectedAt = System.currentTimeMillis();

        for (CandidateAlert candidate : priceAnomalies) {
            out.collect(candidate.toAlert(metric, severity, detectedAt, pinnedRuleVersion));
        }
        if (volumeTrigger != null) {
            out.collect(volumeTrigger.toAlert(metric, severity, detectedAt, pinnedRuleVersion));
        }
    }

    private void logKeyedSkew(boolean closing) {
        String topSymbols = symbolEvaluatedTrades.entrySet().stream()
                .sorted(Map.Entry.<String, Long>comparingByValue(Comparator.reverseOrder())
                        .thenComparing(Map.Entry.comparingByKey()))
                .limit(5)
                .map(e -> e.getKey() + "=" + e.getValue())
                .collect(Collectors.joining(", "));
        LOG.info(
                "[KEYED_SKEW{}] subtask={} windows={} windowTradesSum={} distinctSymbols={} topSymbols=[{}]",
                closing ? "_FINAL" : "",
                subtaskIndex,
                evaluatedWindows,
                evaluatedTrades,
                symbolEvaluatedTrades.size(),
                topSymbols);
    }

    private BigDecimal computeVolumeBaselineMean(List<MinuteSummary> priorMinutes) {
        if (priorMinutes.size() < baselineWarmupMinutes) {
            return null;
        }
        BigDecimal sum = BigDecimal.ZERO;
        int count = 0;
        for (MinuteSummary summary : priorMinutes) {
            if (summary.getVolume() != null) {
                sum = sum.add(summary.getVolume());
                count++;
            }
        }
        if (count < baselineWarmupMinutes) {
            return null;
        }
        return sum.divide(BigDecimal.valueOf(count), FEATURE_SCALE, RoundingMode.HALF_UP);
    }

    private BigDecimal computeTradeCountBaselineMean(List<MinuteSummary> priorMinutes) {
        if (priorMinutes.size() < baselineWarmupMinutes) {
            return null;
        }
        long sum = 0L;
        int count = 0;
        for (MinuteSummary summary : priorMinutes) {
            if (summary.getTradeCount() > 0L) {
                sum += summary.getTradeCount();
                count++;
            }
        }
        if (count < baselineWarmupMinutes) {
            return null;
        }
        return BigDecimal.valueOf(sum).divide(BigDecimal.valueOf(count), FEATURE_SCALE, RoundingMode.HALF_UP);
    }

    private static BigDecimal computeHighLowSpread(WindowMetric metric) {
        if (metric.getFirstPrice() == null
                || metric.getFirstPrice().signum() <= 0
                || metric.getHigh() == null
                || metric.getLow() == null) {
            return null;
        }
        return metric.getHigh()
                .subtract(metric.getLow())
                .divide(metric.getFirstPrice(), FEATURE_SCALE, RoundingMode.HALF_UP);
    }

    private BigDecimal computeReturnZScore(WindowMetric metric, List<MinuteSummary> priorMinutes) throws Exception {
        if (priorMinutes.size() < baselineWarmupMinutes + 1 || metric.getLastPrice() == null) {
            return null;
        }

        List<Double> returns = new ArrayList<>();
        for (int i = 1; i < priorMinutes.size(); i++) {
            MinuteSummary prev = priorMinutes.get(i - 1);
            MinuteSummary curr = priorMinutes.get(i);
            if (curr.getWindowEnd() - prev.getWindowEnd() == ONE_MINUTE_MS
                    && prev.getLastPrice() != null
                    && curr.getLastPrice() != null
                    && prev.getLastPrice().signum() > 0) {
                double prevPrice = prev.getLastPrice().doubleValue();
                double currPrice = curr.getLastPrice().doubleValue();
                returns.add((currPrice - prevPrice) / prevPrice);
            }
        }

        if (returns.size() < baselineWarmupMinutes || returns.size() < 2) {
            return null;
        }

        double sum = 0.0;
        for (double r : returns) {
            sum += r;
        }
        double mean = sum / returns.size();

        double sqDiffSum = 0.0;
        for (double r : returns) {
            double diff = r - mean;
            sqDiffSum += diff * diff;
        }
        double stddev = Math.sqrt(sqDiffSum / (returns.size() - 1));
        if (stddev <= 1e-12 || Double.isNaN(stddev) || Double.isInfinite(stddev)) {
            return null;
        }

        Double currentReturn = null;
        if (metric.getWindowEnd() % ONE_MINUTE_MS == 0L) {
            MinuteSummary prevBoundary = minuteSummaries.get(metric.getWindowEnd() - ONE_MINUTE_MS);
            if (prevBoundary != null
                    && prevBoundary.getLastPrice() != null
                    && prevBoundary.getLastPrice().signum() > 0) {
                double prevPrice = prevBoundary.getLastPrice().doubleValue();
                double currPrice = metric.getLastPrice().doubleValue();
                currentReturn = (currPrice - prevPrice) / prevPrice;
            }
        }
        if (currentReturn == null && metric.getPriceChange() != null) {
            currentReturn = metric.getPriceChange().doubleValue();
        }
        if (currentReturn == null) {
            return null;
        }

        double z = (currentReturn - mean) / stddev;
        return BigDecimal.valueOf(z).setScale(FEATURE_SCALE, RoundingMode.HALF_UP);
    }

    private BigDecimal computeMultiMinuteChange(WindowMetric metric, int minutesBack) throws Exception {
        if (metric.getLastPrice() == null) {
            return null;
        }
        long baseMinuteEnd = (metric.getWindowEnd() / ONE_MINUTE_MS) * ONE_MINUTE_MS;
        long referenceTimestamp = baseMinuteEnd - (long) minutesBack * ONE_MINUTE_MS;
        MinuteSummary reference = minuteSummaries.get(referenceTimestamp);
        if (reference == null || reference.getLastPrice() == null || reference.getLastPrice().signum() <= 0) {
            return null;
        }
        return metric.getLastPrice()
                .subtract(reference.getLastPrice())
                .divide(reference.getLastPrice(), FEATURE_SCALE, RoundingMode.HALF_UP);
    }

    private RuleDefinition resolveRule(
            String symbol,
            String ruleName,
            ReadOnlyBroadcastState<String, RuleDefinition> broadcastState) throws Exception {
        RuleDefinition symbolSpecific = resolveByKey(RuleDefinition.ruleKeyFor(symbol, ruleName), broadcastState);
        if (symbolSpecific != null) {
            return symbolSpecific;
        }
        return resolveByKey(RuleDefinition.ruleKeyFor(RuleDefinition.WILDCARD_SYMBOL, ruleName), broadcastState);
    }

    private RuleDefinition resolveByKey(
            String ruleKey,
            ReadOnlyBroadcastState<String, RuleDefinition> broadcastState) throws Exception {
        RuleDefinition fallback = fallbackRules.get(ruleKey);
        if (pinnedRuleVersion != null || broadcastState == null) {
            return fallback;
        }
        RuleDefinition broadcast = broadcastState.get(ruleKey);
        if (broadcast == null) {
            return fallback;
        }
        if (fallback == null || broadcast.getRuleVersion() > fallback.getRuleVersion()) {
            return broadcast;
        }
        return fallback;
    }

    private static CandidateAlert evaluateFixedPriceMove(WindowMetric metric, RuleDefinition rule) {
        if (!isRuleActive(rule) || metric.getPriceChange() == null) {
            return null;
        }
        if (metric.getPriceChange().abs().compareTo(rule.getThresholdValue()) > 0) {
            return new CandidateAlert(rule, metric.getPriceChange());
        }
        return null;
    }

    private static CandidateAlert evaluateVolumeSurge(
            WindowMetric metric,
            BigDecimal volumeBaselineMean,
            RuleDefinition rule) {
        if (!isRuleActive(rule)
                || volumeBaselineMean == null
                || volumeBaselineMean.signum() <= 0
                || metric.getVolume() == null) {
            return null;
        }
        BigDecimal ratio = metric.getVolume().divide(volumeBaselineMean, FEATURE_SCALE, RoundingMode.HALF_UP);
        if (ratio.compareTo(rule.getThresholdValue()) > 0) {
            return new CandidateAlert(rule, ratio);
        }
        return null;
    }

    private static CandidateAlert evaluateReturnZScore(
            WindowMetric metric,
            BigDecimal returnZScore,
            RuleDefinition rule) {
        if (!isRuleActive(rule) || returnZScore == null) {
            return null;
        }
        if (returnZScore.abs().compareTo(rule.getThresholdValue()) > 0) {
            return new CandidateAlert(rule, returnZScore);
        }
        return null;
    }

    private static CandidateAlert evaluateVwapDeviation(WindowMetric metric, RuleDefinition rule) {
        if (!isRuleActive(rule)
                || metric.getLastPrice() == null
                || metric.getVwap() == null
                || metric.getVwap().signum() <= 0) {
            return null;
        }
        BigDecimal deviation = metric.getLastPrice()
                .subtract(metric.getVwap())
                .abs()
                .divide(metric.getVwap(), FEATURE_SCALE, RoundingMode.HALF_UP);
        if (deviation.compareTo(rule.getThresholdValue()) > 0) {
            return new CandidateAlert(rule, deviation);
        }
        return null;
    }

    private static boolean isRuleActive(RuleDefinition rule) {
        return rule != null
                && rule.isEnabled()
                && rule.getThresholdValue() != null
                && rule.getThresholdValue().signum() >= 0;
    }

    private record CandidateAlert(RuleDefinition rule, BigDecimal observedValue) {

        ThresholdAlert toAlert(
                WindowMetric metric,
                String severity,
                long detectedAt,
                Integer pinnedRuleVersion) {
            int version = pinnedRuleVersion != null ? pinnedRuleVersion : rule.getRuleVersion();
            return new ThresholdAlert(
                    metric.getSymbol(),
                    rule.getRuleName(),
                    version,
                    severity,
                    metric.getWindowEnd(),
                    metric.getWindowStart(),
                    metric.getWindowEnd(),
                    observedValue,
                    rule.getThresholdValue(),
                    metric.isContainsBackfilled(),
                    detectedAt,
                    false,
                    true,
                    rule.getCooldownMs(),
                    metric.getWindowTriggerTime());
        }
    }
}
