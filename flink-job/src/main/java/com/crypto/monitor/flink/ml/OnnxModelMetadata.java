package com.crypto.monitor.flink.ml;

import java.util.List;
import java.util.Objects;

/**
 * Companion JSON schema for exported Isolation Forest ONNX artifacts.
 */
public class OnnxModelMetadata {

    public static final List<String> EXPECTED_FEATURE_NAMES = List.of(
            "priceChange1m",
            "priceChange5m",
            "priceChange15m",
            "highLowSpread",
            "vwapDeviation",
            "log1pVolumeRatio",
            "log1pTradeCountRatio");

    private String modelName;
    private String modelVersion;
    private String algorithm;
    private String inputName;
    private String scoreOutputName;
    private String scoreDirection;
    private List<String> featureNames;
    private double warnThreshold;
    private double criticalThreshold;
    private String trainedAt;
    private String trainingSource;
    private long trainingSampleCount;
    private List<GoldenVector> goldenVectors;

    public OnnxModelMetadata() {
    }

    public void validate() {
        if (isBlank(modelName)) {
            throw new IllegalArgumentException("ONNX metadata modelName must not be blank");
        }
        if (isBlank(modelVersion)) {
            throw new IllegalArgumentException("ONNX metadata modelVersion must not be blank");
        }
        if (isBlank(inputName)) {
            throw new IllegalArgumentException("ONNX metadata inputName must not be blank");
        }
        if (isBlank(scoreOutputName)) {
            throw new IllegalArgumentException("ONNX metadata scoreOutputName must not be blank");
        }
        if (!"NEGATE_RAW".equals(scoreDirection) && !"IDENTITY".equals(scoreDirection)) {
            throw new IllegalArgumentException(
                    "ONNX metadata scoreDirection must be NEGATE_RAW or IDENTITY, got: " + scoreDirection);
        }
        if (!Objects.equals(featureNames, EXPECTED_FEATURE_NAMES)) {
            throw new IllegalArgumentException(
                    "ONNX metadata featureNames mismatch. Expected " + EXPECTED_FEATURE_NAMES + ", got " + featureNames);
        }
        if (!Double.isFinite(warnThreshold) || !Double.isFinite(criticalThreshold)) {
            throw new IllegalArgumentException("ONNX thresholds must be finite numbers");
        }
        if (criticalThreshold < warnThreshold) {
            throw new IllegalArgumentException(
                    "criticalThreshold (" + criticalThreshold + ") must be >= warnThreshold (" + warnThreshold + ")");
        }
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    public String getModelName() {
        return modelName;
    }

    public void setModelName(String modelName) {
        this.modelName = modelName;
    }

    public String getModelVersion() {
        return modelVersion;
    }

    public void setModelVersion(String modelVersion) {
        this.modelVersion = modelVersion;
    }

    public String getAlgorithm() {
        return algorithm;
    }

    public void setAlgorithm(String algorithm) {
        this.algorithm = algorithm;
    }

    public String getInputName() {
        return inputName;
    }

    public void setInputName(String inputName) {
        this.inputName = inputName;
    }

    public String getScoreOutputName() {
        return scoreOutputName;
    }

    public void setScoreOutputName(String scoreOutputName) {
        this.scoreOutputName = scoreOutputName;
    }

    public String getScoreDirection() {
        return scoreDirection;
    }

    public void setScoreDirection(String scoreDirection) {
        this.scoreDirection = scoreDirection;
    }

    public List<String> getFeatureNames() {
        return featureNames;
    }

    public void setFeatureNames(List<String> featureNames) {
        this.featureNames = featureNames;
    }

    public double getWarnThreshold() {
        return warnThreshold;
    }

    public void setWarnThreshold(double warnThreshold) {
        this.warnThreshold = warnThreshold;
    }

    public double getCriticalThreshold() {
        return criticalThreshold;
    }

    public void setCriticalThreshold(double criticalThreshold) {
        this.criticalThreshold = criticalThreshold;
    }

    public String getTrainedAt() {
        return trainedAt;
    }

    public void setTrainedAt(String trainedAt) {
        this.trainedAt = trainedAt;
    }

    public String getTrainingSource() {
        return trainingSource;
    }

    public void setTrainingSource(String trainingSource) {
        this.trainingSource = trainingSource;
    }

    public long getTrainingSampleCount() {
        return trainingSampleCount;
    }

    public void setTrainingSampleCount(long trainingSampleCount) {
        this.trainingSampleCount = trainingSampleCount;
    }

    public List<GoldenVector> getGoldenVectors() {
        return goldenVectors;
    }

    public void setGoldenVectors(List<GoldenVector> goldenVectors) {
        this.goldenVectors = goldenVectors;
    }

    public static class GoldenVector {
        private String name;
        private List<Double> features;
        private double expectedRawScore;
        private double expectedAnomalyScore;
        private String expectedSeverity;

        public GoldenVector() {
        }

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public List<Double> getFeatures() {
            return features;
        }

        public void setFeatures(List<Double> features) {
            this.features = features;
        }

        public double getExpectedRawScore() {
            return expectedRawScore;
        }

        public void setExpectedRawScore(double expectedRawScore) {
            this.expectedRawScore = expectedRawScore;
        }

        public double getExpectedAnomalyScore() {
            return expectedAnomalyScore;
        }

        public void setExpectedAnomalyScore(double expectedAnomalyScore) {
            this.expectedAnomalyScore = expectedAnomalyScore;
        }

        public String getExpectedSeverity() {
            return expectedSeverity;
        }

        public void setExpectedSeverity(String expectedSeverity) {
            this.expectedSeverity = expectedSeverity;
        }
    }
}
