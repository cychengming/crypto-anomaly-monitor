# Stage 7 Design: Real-Time Multivariate Market Anomaly Scoring (ONNX)

> [!NOTE]
> **Status**: Implemented on branch `feat/stage7-onnx`.

---

## 1. Goal & Scope

Add **real-time unsupervised ML inference** inside `CryptoAnomalyMonitorJob` using an **embedded ONNX Runtime** (`com.microsoft.onnxruntime:onnxruntime`) scoring a global **Isolation Forest** model (`scikit-learn` -> `skl2onnx`).

Whereas Stage 4 rules detect single-dimension breaches (e.g., `price_change_1m > 0.5%` or `volume_zscore > 3`), Stage 7 detects **multivariate cross-feature anomalies**—combinations of return, volatility, VWAP divergence, volume surge, and trade-count intensity that look individually plausible yet jointly abnormal (e.g., 8x volume spike with ~0% net price movement, or sharp price displacement on abnormally thin trade count).

---

## 2. Finalized Architecture Decisions

| Area | Decision | Rationale |
|---|---|---|
| **ML Problem** | Multivariate Market Anomaly Scoring inside `CryptoAnomalyMonitorJob` | Complements Stage 4 rule-based alerting with zero label-collection burden |
| **Model Family** | Unsupervised Isolation Forest (`scikit-learn` -> `skl2onnx`) | Needs no manual crash/manipulation labels; ~200 KB model; sub-millisecond CPU inference |
| **Inference Runtime** | Embedded in-process in Flink (`com.microsoft.onnxruntime:onnxruntime`) | Loads `OrtSession` once per subtask in `open()`; avoids extra HTTP hops and scales with Flink parallelism |
| **Multi-Symbol Strategy** | Single global `.onnx` model over 7 scale-invariant features | One model generalizes across all 20 symbols and newly listed pairs without per-coin model sprawl |
| **Training Pipeline** | Python (`uv`) script `ml/train_isolation_forest.py` using Binance public 1m klines + `--source=synthetic` fallback | Trains on authentic multi-coin crypto distributions while remaining reproducible completely offline |
| **Alerting & Telemetry** | Continuous `anomaly_score` + `inference_latency_us` to InfluxDB & Redis; `ML_ISOLATION_FOREST` `ThresholdAlert` (`WARN`/`CRITICAL`) through `AlertSuppressionProcessFunction` | Full Grafana visibility alongside existing price/volume/rule alerts plus cooldown-deduplicated alerting |
| **Packaging & Safety** | External `--onnx-model-path` + companion `.json` metadata, bundled classpath default fallback, warmup gating, and `--onnx-enabled` kill-switch | Supports model upgrades without Java rebuilds, prevents train/serve feature skew, and degrades cleanly |

---

## 3. Architecture & Data Flow

```mermaid
flowchart LR
    KLINES["Binance Historical 1m Klines (or --source=synthetic)"] --> TRAIN["ml/train_isolation_forest.py (uv / scikit-learn / skl2onnx)"]
    TRAIN --> MODEL["models/market-anomaly-iforest-v1.onnx + .json"]

    WM["WindowMetric + 60m MinuteSummary Baseline"] --> EVAL["CryptoAnomalyMonitorJob"]
    EVAL --> RULES["Stage 4 AdaptiveRuleEvaluationFunction"]
    EVAL --> ONNX["Stage 7 OnnxAnomalyScoringFunction (OrtSession in open())"]
    MODEL -. "Loaded at startup (--onnx-model-path / classpath fallback)" .-> ONNX

    ONNX -- "ml_anomaly_scores" --> INFLUX["InfluxDB -> Grafana Panel"]
    ONNX -- "ml_anomaly_score, ml_model_version" --> REDIS["Redis (market:latest:<symbol>)"]
    ONNX -- "ML_ISOLATION_FOREST (WARN / CRITICAL)" --> SUPP["AlertSuppressionProcessFunction"]
    SUPP --> MYSQL["MySQL (alerts)"]
    SUPP --> HOOK["WebhookNotificationSink"]
```

---

## 4. Feature Contract (7 Scale-Invariant Inputs)

All 7 features are computed identically in Python offline training and in Flink's `OnnxAnomalyScoringFunction` after each symbol finishes baseline warmup (`baselineWarmupMinutes`):

| Index | Feature Name | Formula / Definition | Purpose |
|---:|---|---|---|
| `0` | `priceChange1m` | `(lastPrice_1m - firstPrice_1m) / firstPrice_1m` | Immediate 1-minute return |
| `1` | `priceChange5m` | 5-minute return from minute-boundary baseline | Short-horizon momentum |
| `2` | `priceChange15m` | 15-minute return from minute-boundary baseline | Medium-horizon trend/shock |
| `3` | `highLowSpread` | `(high_1m - low_1m) / firstPrice_1m` | Intra-minute range / realized turbulence |
| `4` | `vwapDeviation` | `(lastPrice_1m - vwap_1m) / vwap_1m` | Closing dislocation vs volume-weighted average price |
| `5` | `log1pVolumeRatio` | `ln(1 + volume_1m / max(volumeBaselineMean, eps))` | Compresses heavy-tailed volume spikes |
| `6` | `log1pTradeCountRatio` | `ln(1 + tradeCount_1m / max(tradeCountBaselineMean, eps))` | Captures bursty or abnormally thin trade counts |

---

## 5. Companion Metadata JSON Contract

Every `.onnx` file is paired with a sibling `.json` metadata file (`models/market-anomaly-iforest-v1.json`) validated strictly at Flink operator startup:

```json
{
  "modelName": "market-anomaly-iforest",
  "modelVersion": "v1",
  "algorithm": "IsolationForest",
  "inputName": "features",
  "scoreOutputName": "scores",
  "scoreDirection": "NEGATE_RAW",
  "featureNames": [
    "priceChange1m",
    "priceChange5m",
    "priceChange15m",
    "highLowSpread",
    "vwapDeviation",
    "log1pVolumeRatio",
    "log1pTradeCountRatio"
  ],
  "warnThreshold": 0.05,
  "criticalThreshold": 0.12,
  "trainedAt": "2026-12-27T00:00:00Z",
  "trainingSource": "binance",
  "trainingSampleCount": 12000,
  "goldenVectors": []
}
```

- **Strict validation**: On startup, Java verifies `featureNames` equals the expected 7 features in exact order and matches the ONNX tensor input shape `[-1, 7]`.
- **Score normalization**: `skl2onnx` emits `decision_function(X)` where negative values indicate anomalies; `scoreDirection = "NEGATE_RAW"` computes `anomalyScore = -rawScore` so higher values consistently indicate stronger anomalies (`>= warnThreshold` -> `WARN`, `>= criticalThreshold` -> `CRITICAL`).
- **Warmup fallback for multi-horizon returns**: Once `baselineWarmupMinutes` (`5`) minutes of baselines exist, `priceChange5m` falls back to `priceChange1m` until 5m boundary exists and `priceChange15m` falls back to `priceChange5m` until 15m boundary exists—matching offline Python feature construction identically.

---

## 6. Runtime Safety & Flink Constraints

- **Strict POJO serialization (`pipeline.generic-types=false`)**: `OrtEnvironment`, `OrtSession`, and `ObjectMapper` are `transient` operator fields initialized inside `open()` and closed cleanly in `close()`; emitted events (`MlAnomalyScoreEvent`, `ThresholdAlert`) are strict Flink POJOs.
- **Warmup gating**: Symbols still warming up (`minuteSummaries < baselineWarmupMinutes` or zero baseline means) emit no ML anomaly scores so incomplete 5m/15m returns never produce false positives.
- **Graceful kill-switch**: Passing `--onnx-enabled=false` (or recovering from an explicit fail-safe load check) skips ML scoring without impacting Stage 1–4 rule alerting or Redis market state.

---

## 7. Verification Plan

1. **Python Offline Evaluation (`ml/train_isolation_forest.py`)**: Export `.onnx` + `.json`, run golden feature vectors (normal windows + injected wash-trading / flash-crash / illiquidity anomalies), and record reference scores.
2. **Cross-Runtime Parity Test (Java JUnit)**: Load the exported `.onnx` in `com.microsoft.onnxruntime.OrtSession` and assert Java scores match the Python `onnxruntime` golden reference outputs within `1e-5`.
3. **Flink Serialization Test**: Assert `MlAnomalyScoreEvent` resolves to `PojoTypeInfo` with `pipeline.generic-types=false`.
4. **Flink Operator Harness & MiniCluster E2E Test**: Verify warmup gating, continuous InfluxDB/Redis score emission, `ML_ISOLATION_FOREST` `ThresholdAlert` generation + cooldown suppression, and `--onnx-enabled=false` degradation.
