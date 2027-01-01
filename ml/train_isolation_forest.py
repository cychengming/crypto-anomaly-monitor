#!/usr/bin/env python3
"""
Train a global scale-invariant Isolation Forest on 1-minute crypto market features,
export it to ONNX (IR v9, ai.onnx.ml opset 3), validate Python ONNX Runtime parity,
and emit companion metadata JSON with golden test vectors for Java cross-runtime verification.
"""

from __future__ import annotations

import argparse
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import re
import time
from typing import Iterable

import numpy as np
import onnx
import onnxruntime as ort
import requests
from sklearn.ensemble import IsolationForest
from skl2onnx import convert_sklearn
from skl2onnx.common.data_types import FloatTensorType

FEATURE_NAMES: list[str] = [
    "priceChange1m",
    "priceChange5m",
    "priceChange15m",
    "highLowSpread",
    "vwapDeviation",
    "log1pVolumeRatio",
    "log1pTradeCountRatio",
]

WARMUP_MINUTES = 5
HISTORY_MINUTES = 60
EPS = 1e-9
BINANCE_KLINES_URLS = [
    "https://api.binance.com/api/v3/klines",
    "https://data-api.binance.vision/api/v3/klines",
]


@dataclass(frozen=True)
class KlineBar:
    open_time_ms: int
    open_price: float
    high_price: float
    low_price: float
    close_price: float
    volume: float
    quote_volume: float
    trade_count: int


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Train Isolation Forest & export ONNX model")
    parser.add_argument(
        "--source",
        choices=["binance", "synthetic"],
        default="binance",
        help="Training data source: 'binance' REST historical klines or 'synthetic' fallback",
    )
    parser.add_argument(
        "--symbols",
        default="BTCUSDT,ETHUSDT,SOLUSDT,BNBUSDT,XRPUSDT",
        help="Comma-separated trading symbols",
    )
    parser.add_argument("--days", type=int, default=7, help="Lookback days of 1m klines")
    parser.add_argument("--proxy", default="", help="Optional HTTP/HTTPS proxy URL for Binance REST API")
    parser.add_argument("--output-dir", default="models", help="Output directory for .onnx and .json")
    parser.add_argument("--model-version", default="v1", help="Model version label (e.g. v1)")
    parser.add_argument("--contamination", type=float, default=0.01, help="Isolation Forest contamination")
    parser.add_argument("--seed", type=int, default=42, help="Random seed")
    return parser.parse_args()


def fetch_binance_klines(
    symbol: str,
    days: int,
    proxy: str,
    session: requests.Session | None = None,
) -> list[KlineBar]:
    now_ms = int(time.time() * 1000)
    start_ms = now_ms - days * 24 * 60 * 60 * 1000
    cursor_ms = start_ms
    bars: list[KlineBar] = []
    http = session or requests.Session()
    proxies = {"http": proxy, "https": proxy} if proxy else None
    active_url_idx = 0

    while cursor_ms < now_ms:
        params = {
            "symbol": symbol,
            "interval": "1m",
            "startTime": cursor_ms,
            "endTime": now_ms,
            "limit": 1000,
        }
        resp = None
        while active_url_idx < len(BINANCE_KLINES_URLS):
            url = BINANCE_KLINES_URLS[active_url_idx]
            resp = http.get(url, params=params, proxies=proxies, timeout=15)
            if resp.status_code in (403, 451) and active_url_idx + 1 < len(BINANCE_KLINES_URLS):
                active_url_idx += 1
                continue
            break
        assert resp is not None
        resp.raise_for_status()
        rows = resp.json()
        if not rows:
            break
        for row in rows:
            open_time = int(row[0])
            open_p = float(row[1])
            high_p = float(row[2])
            low_p = float(row[3])
            close_p = float(row[4])
            vol = float(row[5])
            quote_vol = float(row[7])
            trades = int(row[8])
            if open_p > 0.0 and close_p > 0.0 and vol > 0.0 and quote_vol > 0.0 and trades > 0:
                bars.append(
                    KlineBar(
                        open_time_ms=open_time,
                        open_price=open_p,
                        high_price=high_p,
                        low_price=low_p,
                        close_price=close_p,
                        volume=vol,
                        quote_volume=quote_vol,
                        trade_count=trades,
                    )
                )
        last_open = int(rows[-1][0])
        next_cursor = last_open + 60_000
        if next_cursor <= cursor_ms:
            break
        cursor_ms = next_cursor
        if len(rows) < 1000:
            break

    return bars


def generate_synthetic_klines(symbols: list[str], days: int, seed: int) -> dict[str, list[KlineBar]]:
    rng = np.random.default_rng(seed)
    minutes = max(days * 24 * 60, 7200)  # >= 5 days (~7200 bars/symbol => 36k rows for 5 symbols)
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    start_ms = ((now_ms // 60_000) - minutes) * 60_000

    base_prices = {
        "BTCUSDT": 95000.0,
        "ETHUSDT": 3400.0,
        "SOLUSDT": 190.0,
        "BNBUSDT": 680.0,
        "XRPUSDT": 2.35,
    }
    base_volumes = {
        "BTCUSDT": 24.0,
        "ETHUSDT": 280.0,
        "SOLUSDT": 2200.0,
        "BNBUSDT": 420.0,
        "XRPUSDT": 310000.0,
    }
    base_trades = {
        "BTCUSDT": 1400,
        "ETHUSDT": 950,
        "SOLUSDT": 620,
        "BNBUSDT": 380,
        "XRPUSDT": 510,
    }

    series_by_symbol: dict[str, list[KlineBar]] = {}
    for idx, symbol in enumerate(symbols):
        price = base_prices.get(symbol, 100.0 * (idx + 1))
        vol_anchor = base_volumes.get(symbol, 500.0)
        trade_anchor = base_trades.get(symbol, 450)

        bars: list[KlineBar] = []
        vol_regime = 1.0
        for m in range(minutes):
            # Subtle diurnal cycle + AR(1) volatility regime
            diurnal = 1.0 + 0.35 * math.sin(2.0 * math.pi * (m % 1440) / 1440.0)
            vol_regime = max(0.45, min(2.4, 0.96 * vol_regime + 0.04 * rng.lognormal(0.0, 0.25)))

            ret_1m = float(rng.normal(0.0, 0.0011 * vol_regime))
            # Inject rare realistic regime tails (~0.5%) so the contamination quantile boundary is informative
            if rng.random() < 0.005:
                ret_1m *= float(rng.uniform(3.5, 8.0))
                spike_mult = float(rng.uniform(3.0, 7.0))
            else:
                spike_mult = 1.0

            open_p = price
            close_p = max(1e-6, open_p * (1.0 + ret_1m))
            intra_wick = abs(float(rng.normal(0.0, 0.0009 * vol_regime))) * spike_mult
            high_p = max(open_p, close_p) * (1.0 + intra_wick * float(rng.uniform(0.3, 1.0)))
            low_p = max(1e-6, min(open_p, close_p) * (1.0 - intra_wick * float(rng.uniform(0.3, 1.0))))

            volume = max(
                1e-4,
                vol_anchor * diurnal * vol_regime * spike_mult * float(rng.lognormal(0.0, 0.35)),
            )
            # VWAP sits between low and high with small micro-deviation from close
            vwap_weight = float(rng.uniform(0.35, 0.65))
            vwap_p = low_p + vwap_weight * (high_p - low_p)
            quote_volume = volume * vwap_p
            trade_count = max(
                5,
                int(round(trade_anchor * diurnal * (0.7 + 0.3 * vol_regime) * (0.65 + 0.35 * spike_mult) * float(rng.lognormal(0.0, 0.25)))),
            )

            bars.append(
                KlineBar(
                    open_time_ms=start_ms + m * 60_000,
                    open_price=open_p,
                    high_price=high_p,
                    low_price=low_p,
                    close_price=close_p,
                    volume=volume,
                    quote_volume=quote_volume,
                    trade_count=trade_count,
                )
            )
            price = close_p
        series_by_symbol[symbol] = bars

    return series_by_symbol


def build_features(bars_by_symbol: dict[str, list[KlineBar]]) -> np.ndarray:
    rows: list[list[float]] = []

    for bars in bars_by_symbol.values():
        prior_closes: deque[float] = deque(maxlen=HISTORY_MINUTES)
        prior_volumes: deque[float] = deque(maxlen=HISTORY_MINUTES)
        prior_trades: deque[int] = deque(maxlen=HISTORY_MINUTES)

        for bar in bars:
            if (
                len(prior_volumes) >= WARMUP_MINUTES
                and bar.open_price > 0.0
                and bar.volume > 0.0
                and bar.quote_volume > 0.0
            ):
                vwap = bar.quote_volume / bar.volume
                if vwap > 0.0:
                    price_change_1m = (bar.close_price - bar.open_price) / bar.open_price

                    if len(prior_closes) >= 5 and prior_closes[-5] > 0.0:
                        price_change_5m = (bar.close_price - prior_closes[-5]) / prior_closes[-5]
                    else:
                        price_change_5m = price_change_1m

                    if len(prior_closes) >= 15 and prior_closes[-15] > 0.0:
                        price_change_15m = (bar.close_price - prior_closes[-15]) / prior_closes[-15]
                    else:
                        price_change_15m = price_change_5m

                    high_low_spread = (bar.high_price - bar.low_price) / bar.open_price
                    vwap_deviation = (bar.close_price - vwap) / vwap

                    vol_baseline = max(float(np.mean(prior_volumes)), EPS)
                    trade_baseline = max(float(np.mean(prior_trades)), EPS)
                    log1p_volume_ratio = math.log1p(max(0.0, bar.volume / vol_baseline))
                    log1p_trade_ratio = math.log1p(max(0.0, bar.trade_count / trade_baseline))

                    vec = [
                        price_change_1m,
                        price_change_5m,
                        price_change_15m,
                        high_low_spread,
                        vwap_deviation,
                        log1p_volume_ratio,
                        log1p_trade_ratio,
                    ]
                    if all(math.isfinite(v) for v in vec):
                        rows.append(vec)

            prior_closes.append(bar.close_price)
            prior_volumes.append(bar.volume)
            prior_trades.append(bar.trade_count)

    if not rows:
        raise RuntimeError("No valid feature rows generated for training.")
    return np.asarray(rows, dtype=np.float32)


def classify_severity(anomaly_score: float, warn_threshold: float, critical_threshold: float) -> str:
    if anomaly_score >= critical_threshold:
        return "CRITICAL"
    if anomaly_score >= warn_threshold:
        return "WARN"
    return "NORMAL"


def select_score_output(session: ort.InferenceSession) -> str:
    outputs = session.get_outputs()
    for out in outputs:
        if "score" in out.name.lower() and "float" in out.type.lower():
            return out.name
    for out in outputs:
        if "float" in out.type.lower():
            return out.name
    raise RuntimeError(f"Could not find float score output in ONNX model outputs: {[o.name for o in outputs]}")


def resolve_safe_output_paths(raw_output_dir: str, raw_model_version: str) -> tuple[Path, Path, Path, str]:
    version_match = re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,31}", raw_model_version.strip())
    if version_match is None:
        raise ValueError(f"Invalid --model-version (expected [A-Za-z0-9._-]+): {raw_model_version!r}")
    safe_version = version_match.group(0)

    base_dir = Path.cwd().resolve()
    candidate_dir = Path(os.path.abspath(os.path.join(str(base_dir), raw_output_dir)))
    base_prefix = str(base_dir) + os.sep
    if candidate_dir != base_dir and not str(candidate_dir).startswith(base_prefix):
        raise ValueError(f"--output-dir must stay inside {base_dir}: {raw_output_dir!r}")

    candidate_dir.mkdir(parents=True, exist_ok=True)
    dir_prefix = str(candidate_dir) + os.sep
    model_stem = f"market-anomaly-iforest-{safe_version}"
    onnx_path = Path(os.path.abspath(os.path.join(str(candidate_dir), f"{model_stem}.onnx")))
    meta_path = Path(os.path.abspath(os.path.join(str(candidate_dir), f"{model_stem}.json")))
    if not str(onnx_path).startswith(dir_prefix) or not str(meta_path).startswith(dir_prefix):
        raise ValueError("Resolved model artifact path escaped output directory.")

    return candidate_dir, onnx_path, meta_path, safe_version


def main() -> None:
    args = parse_args()
    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    _, onnx_path, meta_path, safe_version = resolve_safe_output_paths(
        args.output_dir, args.model_version
    )

    training_source = args.source
    bars_by_symbol: dict[str, list[KlineBar]] = {}

    if args.source == "binance":
        http = requests.Session()
        for symbol in symbols:
            symbol_bars = fetch_binance_klines(symbol, args.days, args.proxy, session=http)
            print(f"[INFO] Fetched {len(symbol_bars)} 1m klines for {symbol} from Binance")
            bars_by_symbol[symbol] = symbol_bars
    else:
        bars_by_symbol = generate_synthetic_klines(symbols, args.days, args.seed)
        total_bars = sum(len(v) for v in bars_by_symbol.values())
        print(f"[INFO] Generated {total_bars} synthetic 1m klines across {len(symbols)} symbols")

    X = build_features(bars_by_symbol)
    print(f"[INFO] Built training matrix X shape={X.shape}, dtype={X.dtype}")

    model = IsolationForest(
        n_estimators=100,
        max_samples=min(256, len(X)),
        contamination=args.contamination,
        random_state=args.seed,
        n_jobs=1,
    )
    model.fit(X)

    onnx_model = convert_sklearn(
        model,
        name="market_anomaly_iforest",
        initial_types=[("features", FloatTensorType([None, len(FEATURE_NAMES)]))],
        target_opset={"": 17, "ai.onnx.ml": 3},
    )
    # Pin IR version <= 9 for broad Java onnxruntime compatibility.
    onnx_model.ir_version = 9
    onnx.checker.check_model(onnx_model)

    onnx.save_model(onnx_model, str(onnx_path))

    ort_sess = ort.InferenceSession(str(onnx_path), providers=["CPUExecutionProvider"])
    input_name = ort_sess.get_inputs()[0].name
    score_output_name = select_score_output(ort_sess)

    # Verify ONNX Runtime matches sklearn decision_function on a sample batch.
    sample_X = X[: min(256, len(X))]
    sk_raw = model.decision_function(sample_X).astype(np.float64)
    ort_raw = np.asarray(
        ort_sess.run([score_output_name], {input_name: sample_X})[0], dtype=np.float64
    ).reshape(-1)
    max_sk_diff = float(np.max(np.abs(sk_raw - ort_raw)))
    print(f"[INFO] Max |sklearn.decision_function - ORT| over {len(sample_X)} samples: {max_sk_diff:.3e}")

    # sklearn decision_function is negative for anomalies => negate so higher anomalyScore = more anomalous.
    train_raw = np.asarray(
        ort_sess.run([score_output_name], {input_name: X})[0], dtype=np.float64
    ).reshape(-1)
    train_anomaly_scores = -train_raw

    warn_threshold = float(max(0.0, np.quantile(train_anomaly_scores, 0.99)))
    critical_threshold = float(max(warn_threshold + 0.04, np.quantile(train_anomaly_scores, 0.999)))

    # 5 deterministic golden vectors for Python <-> Java ONNX Runtime parity and sanity checks
    candidate_vectors: list[tuple[str, list[float]]] = [
        ("normal_calm", [0.0002, 0.0005, 0.0010, 0.0008, 0.0001, 0.65, 0.68]),
        ("normal_active", [-0.0009, -0.0015, 0.0020, 0.0018, -0.0004, 0.85, 0.82]),
        ("anomaly_flash_crash", [-0.0480, -0.0620, -0.0750, 0.0580, -0.0250, 2.75, 2.40]),
        ("anomaly_wash_trade_volume", [0.0002, 0.0003, 0.0004, 0.0180, -0.0095, 5.80, 0.05]),
        ("anomaly_vwap_dislocation", [0.0280, 0.0310, 0.0350, 0.0420, 0.0210, 2.30, 2.15]),
    ]
    gv_matrix = np.asarray([vals for _, vals in candidate_vectors], dtype=np.float32)
    gv_raw_scores = np.asarray(
        ort_sess.run([score_output_name], {input_name: gv_matrix})[0], dtype=np.float64
    ).reshape(-1)

    golden_vectors = []
    for (name, features), raw in zip(candidate_vectors, gv_raw_scores):
        raw_f = float(raw)
        anomaly_f = float(-raw)
        severity = classify_severity(anomaly_f, warn_threshold, critical_threshold)
        golden_vectors.append(
            {
                "name": name,
                "features": [float(v) for v in features],
                "expectedRawScore": raw_f,
                "expectedAnomalyScore": anomaly_f,
                "expectedSeverity": severity,
            }
        )
        print(
            f"[GOLDEN] {name:26s} raw={raw_f:+.6f} anomaly={anomaly_f:+.6f} severity={severity}"
        )

    normal_scores = [g["expectedAnomalyScore"] for g in golden_vectors if g["name"].startswith("normal_")]
    anomaly_scores = [g["expectedAnomalyScore"] for g in golden_vectors if g["name"].startswith("anomaly_")]
    if max(normal_scores) >= min(anomaly_scores):
        raise RuntimeError(
            f"Sanity check failed: normal scores {normal_scores} overlapped anomaly scores {anomaly_scores}"
        )
    for g in golden_vectors:
        if g["name"].startswith("normal_") and g["expectedSeverity"] != "NORMAL":
            raise RuntimeError(f"Expected NORMAL for {g['name']}, got {g['expectedSeverity']}")
        if g["name"].startswith("anomaly_") and g["expectedSeverity"] == "NORMAL":
            raise RuntimeError(f"Expected WARN/CRITICAL for {g['name']}, got NORMAL")

    metadata = {
        "modelName": "market-anomaly-iforest",
        "modelVersion": safe_version,
        "algorithm": "IsolationForest",
        "inputName": input_name,
        "scoreOutputName": score_output_name,
        "scoreDirection": "NEGATE_RAW",
        "featureNames": FEATURE_NAMES,
        "warnThreshold": warn_threshold,
        "criticalThreshold": critical_threshold,
        "trainedAt": datetime.now(timezone.utc).isoformat(),
        "trainingSource": training_source,
        "trainingSampleCount": int(len(X)),
        "goldenVectors": golden_vectors,
    }
    meta_path.write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")

    print(
        f"[DONE] Saved ONNX model ({onnx_path.stat().st_size} bytes) to {onnx_path} "
        f"and metadata to {meta_path}"
    )
    print(f"[DONE] warnThreshold={warn_threshold:.6f}, criticalThreshold={critical_threshold:.6f}")


if __name__ == "__main__":
    main()
