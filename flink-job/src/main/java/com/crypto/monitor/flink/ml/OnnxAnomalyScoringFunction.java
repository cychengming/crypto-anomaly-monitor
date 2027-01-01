package com.crypto.monitor.flink.ml;

import com.crypto.monitor.common.model.MlAnomalyScoreEvent;
import com.crypto.monitor.common.model.RuleDefinition;
import com.crypto.monitor.common.model.SymbolFeatureSnapshot;
import com.crypto.monitor.common.model.ThresholdAlert;
import java.math.BigDecimal;
import java.math.RoundingMode;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Scores warmed-up {@link SymbolFeatureSnapshot} records using an embedded ONNX Isolation Forest
 * model, emitting continuous {@link MlAnomalyScoreEvent}s, enriched snapshots for Redis, and
 * {@code ML_ISOLATION_FOREST} alerts into the shared cooldown suppression pipeline.
 */
public class OnnxAnomalyScoringFunction
        extends KeyedProcessFunction<String, SymbolFeatureSnapshot, MlAnomalyScoreEvent> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(OnnxAnomalyScoringFunction.class);
    private static final int SCORE_SCALE = 6;
    private static final long ONE_MINUTE_MS = 60_000L;

    public static final OutputTag<ThresholdAlert> ML_ALERT_TAG =
            new OutputTag<>("ml-anomaly-alerts", TypeInformation.of(ThresholdAlert.class)) {
            };

    public static final OutputTag<SymbolFeatureSnapshot> ENRICHED_SNAPSHOT_TAG =
            new OutputTag<>("enriched-feature-snapshots", TypeInformation.of(SymbolFeatureSnapshot.class)) {
            };

    private final boolean onnxEnabled;
    private final String modelPath;
    private final Double warnThresholdOverride;
    private final Double criticalThresholdOverride;
    private final long alertCooldownMs;

    private transient OnnxIsolationForestScorer scorer;

    public OnnxAnomalyScoringFunction(
            boolean onnxEnabled,
            String modelPath,
            Double warnThresholdOverride,
            Double criticalThresholdOverride,
            long alertCooldownMs) {
        this.onnxEnabled = onnxEnabled;
        this.modelPath = modelPath;
        this.warnThresholdOverride = warnThresholdOverride;
        this.criticalThresholdOverride = criticalThresholdOverride;
        this.alertCooldownMs = Math.max(0L, alertCooldownMs);
    }

    @Override
    public void open(OpenContext openContext) throws Exception {
        if (!onnxEnabled) {
            LOG.info("ONNX ML anomaly scoring is disabled (--onnx-enabled=false); passing snapshots through.");
            return;
        }
        this.scorer = OnnxIsolationForestScorer.load(
                modelPath,
                warnThresholdOverride,
                criticalThresholdOverride);
        OnnxModelMetadata meta = scorer.getMetadata();
        LOG.info(
                "Loaded ONNX Isolation Forest model={} version={} source={} warnThreshold={} criticalThreshold={}",
                meta.getModelName(),
                meta.getModelVersion(),
                (modelPath == null || modelPath.isBlank()) ? "classpath" : modelPath,
                scorer.getWarnThreshold(),
                scorer.getCriticalThreshold());
    }

    @Override
    public void close() throws Exception {
        if (scorer != null) {
            scorer.close();
            scorer = null;
        }
    }

    @Override
    public void processElement(
            SymbolFeatureSnapshot snapshot,
            Context ctx,
            Collector<MlAnomalyScoreEvent> out) throws Exception {
        if (snapshot == null || snapshot.getSymbol() == null) {
            return;
        }
        if (!onnxEnabled || scorer == null || !hasCompleteBaselineFeatures(snapshot)) {
            ctx.output(ENRICHED_SNAPSHOT_TAG, snapshot);
            return;
        }

        float[] features = buildFeatureVector(snapshot);
        if (features == null) {
            ctx.output(ENRICHED_SNAPSHOT_TAG, snapshot);
            return;
        }

        OnnxIsolationForestScorer.ScoreResult result = scorer.score(features);
        OnnxModelMetadata meta = scorer.getMetadata();

        BigDecimal anomalyScoreBd = BigDecimal.valueOf(result.anomalyScore())
                .setScale(SCORE_SCALE, RoundingMode.HALF_UP);
        BigDecimal rawScoreBd = BigDecimal.valueOf(result.rawScore())
                .setScale(SCORE_SCALE, RoundingMode.HALF_UP);

        double volRatioVal = snapshot.getVolume1m().doubleValue()
                / snapshot.getVolumeBaselineMean().doubleValue();
        double tradeRatioVal = (double) snapshot.getTradeCount1m()
                / snapshot.getTradeCountBaselineMean().doubleValue();
        BigDecimal volRatioBd = BigDecimal.valueOf(volRatioVal).setScale(4, RoundingMode.HALF_UP);
        BigDecimal tradeRatioBd = BigDecimal.valueOf(tradeRatioVal).setScale(4, RoundingMode.HALF_UP);

        long windowEnd = snapshot.getEventTime();
        long windowStart = snapshot.getWindowStart() > 0L
                ? snapshot.getWindowStart()
                : Math.max(0L, windowEnd - ONE_MINUTE_MS);

        out.collect(new MlAnomalyScoreEvent(
                snapshot.getSymbol(),
                windowEnd,
                windowStart,
                windowEnd,
                meta.getModelName(),
                meta.getModelVersion(),
                anomalyScoreBd,
                rawScoreBd,
                result.anomaly(),
                result.severity(),
                result.latencyUs(),
                snapshot.getPriceChange1m(),
                snapshot.getHighLowSpread(),
                volRatioBd,
                tradeRatioBd));

        SymbolFeatureSnapshot enriched = snapshot.copy();
        enriched.setMlAnomalyScore(anomalyScoreBd);
        enriched.setMlModelVersion(meta.getModelVersion());
        ctx.output(ENRICHED_SNAPSHOT_TAG, enriched);

        if (result.anomaly()) {
            ThresholdAlert alert = new ThresholdAlert(
                    snapshot.getSymbol(),
                    RuleDefinition.ML_ISOLATION_FOREST,
                    parseModelVersionInt(meta.getModelVersion()),
                    result.severity(),
                    windowEnd,
                    windowStart,
                    windowEnd,
                    anomalyScoreBd,
                    BigDecimal.valueOf(result.appliedThreshold()).setScale(SCORE_SCALE, RoundingMode.HALF_UP),
                    snapshot.isContainsBackfilled(),
                    System.currentTimeMillis(),
                    false,
                    true,
                    alertCooldownMs,
                    0L);
            ctx.output(ML_ALERT_TAG, alert);
        }
    }

    static boolean hasCompleteBaselineFeatures(SymbolFeatureSnapshot snapshot) {
        return snapshot.getLatestPrice() != null
                && snapshot.getVwap1m() != null
                && snapshot.getVwap1m().signum() > 0
                && snapshot.getPriceChange1m() != null
                && snapshot.getHighLowSpread() != null
                && snapshot.getVolume1m() != null
                && snapshot.getVolume1m().signum() >= 0
                && snapshot.getVolumeBaselineMean() != null
                && snapshot.getVolumeBaselineMean().signum() > 0
                && snapshot.getTradeCountBaselineMean() != null
                && snapshot.getTradeCountBaselineMean().signum() > 0;
    }

    static float[] buildFeatureVector(SymbolFeatureSnapshot snapshot) {
        double p1m = snapshot.getPriceChange1m().doubleValue();
        double p5m = snapshot.getPriceChange5m() != null ? snapshot.getPriceChange5m().doubleValue() : p1m;
        double p15m = snapshot.getPriceChange15m() != null ? snapshot.getPriceChange15m().doubleValue() : p5m;
        double spread = snapshot.getHighLowSpread().doubleValue();
        double latest = snapshot.getLatestPrice().doubleValue();
        double vwap = snapshot.getVwap1m().doubleValue();
        double vwapDev = (latest - vwap) / vwap;
        double volRatio = Math.max(0.0, snapshot.getVolume1m().doubleValue() / snapshot.getVolumeBaselineMean().doubleValue());
        double tradeRatio = Math.max(0.0, (double) snapshot.getTradeCount1m() / snapshot.getTradeCountBaselineMean().doubleValue());

        float[] features = new float[]{
                (float) p1m,
                (float) p5m,
                (float) p15m,
                (float) spread,
                (float) vwapDev,
                (float) Math.log1p(volRatio),
                (float) Math.log1p(tradeRatio)
        };
        for (float f : features) {
            if (!Float.isFinite(f)) {
                return null;
            }
        }
        return features;
    }

    private static int parseModelVersionInt(String modelVersion) {
        if (modelVersion == null || modelVersion.isBlank()) {
            return 1;
        }
        String digits = modelVersion.replaceAll("[^0-9]", "");
        if (digits.isEmpty()) {
            return 1;
        }
        try {
            return Math.max(1, Integer.parseInt(digits));
        } catch (NumberFormatException ignored) {
            return 1;
        }
    }
}
