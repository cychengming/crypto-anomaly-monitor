package com.crypto.monitor.flink.ml;

import ai.onnxruntime.NodeInfo;
import ai.onnxruntime.OnnxTensor;
import ai.onnxruntime.OnnxValue;
import ai.onnxruntime.OrtEnvironment;
import ai.onnxruntime.OrtException;
import ai.onnxruntime.OrtSession;
import ai.onnxruntime.TensorInfo;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStream;
import java.nio.FloatBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;

/**
 * Embedded ONNX Runtime scorer for the 7-feature global Isolation Forest model.
 * Keeps {@link OrtEnvironment} as JVM singleton and closes only the per-subtask {@link OrtSession}.
 */
public final class OnnxIsolationForestScorer implements AutoCloseable {

    public static final String DEFAULT_CLASSPATH_MODEL = "models/market-anomaly-iforest-v1.onnx";
    public static final String DEFAULT_CLASSPATH_METADATA = "models/market-anomaly-iforest-v1.json";

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final int FEATURE_COUNT = OnnxModelMetadata.EXPECTED_FEATURE_NAMES.size();

    private final OrtEnvironment environment;
    private final OrtSession session;
    private final OnnxModelMetadata metadata;
    private final double warnThreshold;
    private final double criticalThreshold;
    private final boolean negateRawScore;

    public record ScoreResult(
            double rawScore,
            double anomalyScore,
            boolean anomaly,
            String severity,
            double appliedThreshold,
            long latencyUs) {
    }

    private OnnxIsolationForestScorer(
            OrtEnvironment environment,
            OrtSession session,
            OnnxModelMetadata metadata,
            double warnThreshold,
            double criticalThreshold) {
        this.environment = environment;
        this.session = session;
        this.metadata = metadata;
        this.warnThreshold = warnThreshold;
        this.criticalThreshold = criticalThreshold;
        this.negateRawScore = "NEGATE_RAW".equals(metadata.getScoreDirection());
    }

    public static OnnxIsolationForestScorer load(
            String externalModelPath,
            Double warnThresholdOverride,
            Double criticalThresholdOverride) throws IOException, OrtException {
        byte[] modelBytes;
        OnnxModelMetadata metadata;
        if (externalModelPath != null && !externalModelPath.isBlank()) {
            Path modelFile = Path.of(externalModelPath.trim());
            Path metaFile = resolveMetadataPath(modelFile);
            modelBytes = Files.readAllBytes(modelFile);
            metadata = OBJECT_MAPPER.readValue(Files.readAllBytes(metaFile), OnnxModelMetadata.class);
        } else {
            modelBytes = readClasspathResource(DEFAULT_CLASSPATH_MODEL);
            byte[] metaBytes = readClasspathResource(DEFAULT_CLASSPATH_METADATA);
            metadata = OBJECT_MAPPER.readValue(metaBytes, OnnxModelMetadata.class);
        }

        metadata.validate();
        double effectiveWarn = warnThresholdOverride != null ? warnThresholdOverride : metadata.getWarnThreshold();
        double effectiveCritical =
                criticalThresholdOverride != null ? criticalThresholdOverride : metadata.getCriticalThreshold();
        if (!Double.isFinite(effectiveWarn) || !Double.isFinite(effectiveCritical) || effectiveCritical < effectiveWarn) {
            throw new IllegalArgumentException(
                    "Invalid effective ONNX thresholds: warn=" + effectiveWarn + ", critical=" + effectiveCritical);
        }

        OrtEnvironment env = OrtEnvironment.getEnvironment();
        OrtSession session;
        try (OrtSession.SessionOptions options = new OrtSession.SessionOptions()) {
            options.setIntraOpNumThreads(1);
            options.setInterOpNumThreads(1);
            session = env.createSession(modelBytes, options);
        }
        try {
            validateSessionSchema(session, metadata);
            return new OnnxIsolationForestScorer(env, session, metadata, effectiveWarn, effectiveCritical);
        } catch (RuntimeException | OrtException ex) {
            session.close();
            throw ex;
        }
    }

    public ScoreResult score(float[] features) throws OrtException {
        if (features == null || features.length != FEATURE_COUNT) {
            throw new IllegalArgumentException(
                    "Expected " + FEATURE_COUNT + " features, got " + (features == null ? 0 : features.length));
        }
        for (int i = 0; i < features.length; i++) {
            if (!Float.isFinite(features[i])) {
                throw new IllegalArgumentException("Non-finite feature at index " + i + ": " + features[i]);
            }
        }

        long startNanos = System.nanoTime();
        long[] shape = new long[]{1L, FEATURE_COUNT};
        double rawScore;
        try (OnnxTensor tensor = OnnxTensor.createTensor(environment, FloatBuffer.wrap(features), shape);
             OrtSession.Result result = session.run(Map.of(metadata.getInputName(), tensor))) {
            Optional<OnnxValue> outputValue = result.get(metadata.getScoreOutputName());
            if (outputValue.isEmpty()) {
                throw new IllegalStateException(
                        "Missing ONNX score output node: " + metadata.getScoreOutputName());
            }
            rawScore = extractScalarScore(outputValue.get().getValue());
        }
        long elapsedUs = Math.max(1L, (System.nanoTime() - startNanos) / 1_000L);

        double anomalyScore = negateRawScore ? -rawScore : rawScore;
        String severity;
        boolean anomaly;
        double appliedThreshold;
        if (anomalyScore >= criticalThreshold) {
            severity = "CRITICAL";
            anomaly = true;
            appliedThreshold = criticalThreshold;
        } else if (anomalyScore >= warnThreshold) {
            severity = "WARN";
            anomaly = true;
            appliedThreshold = warnThreshold;
        } else {
            severity = "NORMAL";
            anomaly = false;
            appliedThreshold = warnThreshold;
        }

        return new ScoreResult(rawScore, anomalyScore, anomaly, severity, appliedThreshold, elapsedUs);
    }

    public OnnxModelMetadata getMetadata() {
        return metadata;
    }

    public double getWarnThreshold() {
        return warnThreshold;
    }

    public double getCriticalThreshold() {
        return criticalThreshold;
    }

    @Override
    public void close() throws OrtException {
        session.close();
    }

    private static void validateSessionSchema(OrtSession session, OnnxModelMetadata metadata) throws OrtException {
        Map<String, NodeInfo> inputs = session.getInputInfo();
        NodeInfo inputInfo = inputs.get(metadata.getInputName());
        if (inputInfo == null) {
            throw new IllegalArgumentException(
                    "ONNX model does not expose expected input '" + metadata.getInputName()
                            + "', found: " + inputs.keySet());
        }
        if (inputInfo.getInfo() instanceof TensorInfo tensorInfo) {
            long[] shape = tensorInfo.getShape();
            if (shape.length != 2 || (shape[1] != -1 && shape[1] != FEATURE_COUNT)) {
                throw new IllegalArgumentException(
                        "ONNX model input shape must be [-1, " + FEATURE_COUNT + "], got rank=" + shape.length
                                + (shape.length >= 2 ? " cols=" + shape[1] : ""));
            }
        }
        Map<String, NodeInfo> outputs = session.getOutputInfo();
        if (!outputs.containsKey(metadata.getScoreOutputName())) {
            throw new IllegalArgumentException(
                    "ONNX model does not expose expected score output '" + metadata.getScoreOutputName()
                            + "', found: " + outputs.keySet());
        }
    }

    private static double extractScalarScore(Object rawValue) {
        if (rawValue instanceof float[][] matrix && matrix.length > 0 && matrix[0].length > 0) {
            return matrix[0][0];
        }
        if (rawValue instanceof float[] vector && vector.length > 0) {
            return vector[0];
        }
        if (rawValue instanceof double[][] matrix && matrix.length > 0 && matrix[0].length > 0) {
            return matrix[0][0];
        }
        if (rawValue instanceof double[] vector && vector.length > 0) {
            return vector[0];
        }
        throw new IllegalStateException(
                "Unsupported ONNX score output value type: " + (rawValue == null ? "null" : rawValue.getClass()));
    }

    private static Path resolveMetadataPath(Path modelFile) {
        String filename = modelFile.getFileName().toString();
        String metaName = filename.endsWith(".onnx")
                ? filename.substring(0, filename.length() - ".onnx".length()) + ".json"
                : filename + ".json";
        return modelFile.resolveSibling(metaName);
    }

    private static byte[] readClasspathResource(String resourcePath) throws IOException {
        try (InputStream is = OnnxIsolationForestScorer.class.getClassLoader().getResourceAsStream(resourcePath)) {
            if (is == null) {
                throw new IOException("Classpath ONNX resource not found: " + resourcePath);
            }
            return is.readAllBytes();
        }
    }
}
