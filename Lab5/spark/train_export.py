"""Обучение модели ранжирования рекомендаций, экспорт в ONNX и логирование в MLflow.

Сравнивает LogisticRegression и GradientBoostingClassifier на реальных данных
E-commerce Clickstream (вариант 5, обучение 2019-10-04, тест 2019-10-05),
проверяет качество на холодных пользователях, прирост CTR в top-20%,
экспортирует лучшую модель в ONNX и сравнивает задержку sklearn vs ONNX Runtime.
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import mlflow
import numpy as np
import onnxruntime as ort
import pandas as pd
from skl2onnx import convert_sklearn
from skl2onnx.common.data_types import FloatTensorType
from sklearn.ensemble import GradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, f1_score, roc_auc_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from shared.features import PARQUET_FEATURE_COLUMNS  # noqa: E402

DATA_DIR = ROOT / "data"
MODELS_DIR = ROOT / "model_server" / "models"
WORK_DIR = ROOT / "work"


def eval_ctr_lift(y_true: np.ndarray, scores: np.ndarray, top_frac: float = 0.20) -> dict[str, float]:
    n = len(y_true)
    k = max(1, int(n * top_frac))
    order = np.argsort(-scores)
    base_ctr = float(np.mean(y_true))
    top_ctr = float(np.mean(y_true[order[:k]]))
    lift_pct = ((top_ctr - base_ctr) / max(base_ctr, 1e-9)) * 100.0
    return {
        "base_ctr": round(base_ctr, 5),
        "top20_ctr": round(top_ctr, 5),
        "ctr_lift_pct": round(lift_pct, 2),
    }


def benchmark_inference(model, onnx_path: Path, X_sample: np.ndarray, n_iters: int = 1000) -> dict:
    # Одиночные запросы (batch=1)
    x1 = X_sample[:1].astype(np.float32)
    sk_times = []
    for _ in range(n_iters):
        t0 = time.perf_counter()
        _ = model.predict_proba(x1)[:, 1]
        sk_times.append((time.perf_counter() - t0) * 1000.0)

    opts = ort.SessionOptions()
    opts.intra_op_num_threads = 1
    opts.inter_op_num_threads = 1
    sess = ort.InferenceSession(str(onnx_path), sess_options=opts, providers=["CPUExecutionProvider"])
    inp_name = sess.get_inputs()[0].name
    # Прогрев
    for _ in range(50):
        sess.run(None, {inp_name: x1})

    ort_times = []
    for _ in range(n_iters):
        t0 = time.perf_counter()
        _ = sess.run(None, {inp_name: x1})[1][:, 1]
        ort_times.append((time.perf_counter() - t0) * 1000.0)

    # Батч-инференс (batch=32)
    x32 = X_sample[:32].astype(np.float32)
    ort_batch_times = []
    for _ in range(500):
        t0 = time.perf_counter()
        _ = sess.run(None, {inp_name: x32})[1][:, 1]
        ort_batch_times.append((time.perf_counter() - t0) * 1000.0)

    return {
        "sklearn_single_p50_ms": round(float(np.percentile(sk_times, 50)), 4),
        "sklearn_single_p95_ms": round(float(np.percentile(sk_times, 95)), 4),
        "onnx_single_p50_ms": round(float(np.percentile(ort_times, 50)), 4),
        "onnx_single_p95_ms": round(float(np.percentile(ort_times, 95)), 4),
        "onnx_single_p99_ms": round(float(np.percentile(ort_times, 99)), 4),
        "onnx_batch32_p95_ms": round(float(np.percentile(ort_batch_times, 95)), 4),
        "onnx_batch32_per_item_ms": round(float(np.percentile(ort_batch_times, 95)) / 32.0, 5),
        "speedup_p95_x": round(float(np.percentile(sk_times, 95) / max(np.percentile(ort_times, 95), 1e-6)), 2),
    }


def main() -> None:
    MODELS_DIR.mkdir(parents=True, exist_ok=True)
    WORK_DIR.mkdir(parents=True, exist_ok=True)

    train_df = pd.read_parquet(DATA_DIR / "train_pairs.parquet")
    test_df = pd.read_parquet(DATA_DIR / "test_pairs.parquet")
    seed_meta = json.loads((DATA_DIR / "seed_features.json").read_text(encoding="utf-8"))["meta"]

    X_train = train_df[PARQUET_FEATURE_COLUMNS].to_numpy(dtype=np.float32)
    y_train = train_df["label"].to_numpy(dtype=np.int32)
    X_test = test_df[PARQUET_FEATURE_COLUMNS].to_numpy(dtype=np.float32)
    y_test = test_df["label"].to_numpy(dtype=np.int32)
    cold_mask = test_df["is_cold_user"].to_numpy(dtype=np.int32) == 1

    # Базовая эвристика: популярность / сглаженная конверсия товара (p_cart_rate)
    heur_scores = test_df["p_cart_rate"].to_numpy(dtype=np.float32)
    heur_auc = float(roc_auc_score(y_test, heur_scores))
    heur_ctr = eval_ctr_lift(y_test, heur_scores)

    mlflow.set_tracking_uri(f"sqlite:///{WORK_DIR / 'mlflow.db'}")
    mlflow.set_experiment("bigdata_lab5_streaming_reco")

    candidates = {
        "logreg_v1": Pipeline(
            [
                ("scaler", StandardScaler()),
                ("clf", LogisticRegression(max_iter=500, C=1.0, random_state=42)),
            ]
        ),
        "gboost_v1": Pipeline(
            [
                ("clf", GradientBoostingClassifier(n_estimators=45, max_depth=3, learning_rate=0.1, random_state=42)),
            ]
        ),
    }

    results = {}
    best_name = None
    best_auc = -1.0
    best_model = None
    best_run_id = None

    for name, pipe in candidates.items():
        t0 = time.perf_counter()
        pipe.fit(X_train, y_train)
        fit_sec = time.perf_counter() - t0

        probs = pipe.predict_proba(X_test)[:, 1]
        auc = float(roc_auc_score(y_test, probs))
        pr_auc = float(average_precision_score(y_test, probs))
        preds_bin = (probs >= np.quantile(probs, 0.80)).astype(int)
        f1 = float(f1_score(y_test, preds_bin))
        ctr = eval_ctr_lift(y_test, probs)
        cold_auc = float(roc_auc_score(y_test[cold_mask], probs[cold_mask])) if cold_mask.sum() > 20 else auc
        cold_ctr = eval_ctr_lift(y_test[cold_mask], probs[cold_mask]) if cold_mask.sum() > 20 else ctr
        warm_auc = float(roc_auc_score(y_test[~cold_mask], probs[~cold_mask])) if (~cold_mask).sum() > 20 else auc

        onnx_tmp = MODELS_DIR / f"{name}.onnx"
        initial_type = [("input", FloatTensorType([None, X_train.shape[1]]))]
        onnx_model = convert_sklearn(
            pipe,
            initial_types=initial_type,
            options={id(pipe.named_steps["clf"]): {"zipmap": False}},
            target_opset=15,
        )
        onnx_tmp.write_bytes(onnx_model.SerializeToString())

        # Сверка точности ONNX vs sklearn
        sess = ort.InferenceSession(str(onnx_tmp), providers=["CPUExecutionProvider"])
        inp_name = sess.get_inputs()[0].name
        onnx_probs = sess.run(None, {inp_name: X_test[:500]})[1][:, 1]
        max_diff = float(np.max(np.abs(probs[:500] - onnx_probs)))
        assert max_diff < 1e-4, f"ONNX mismatch for {name}: {max_diff}"

        bench = benchmark_inference(pipe, onnx_tmp, X_test, n_iters=1000)

        with mlflow.start_run(run_name=name) as run:
            mlflow.log_params({"model_name": name, "n_features": X_train.shape[1], "train_rows": len(X_train)})
            mlflow.log_metrics(
                {
                    "roc_auc": auc,
                    "pr_auc": pr_auc,
                    "f1_top20": f1,
                    "ctr_lift_pct": ctr["ctr_lift_pct"],
                    "cold_user_auc": cold_auc,
                    "warm_user_auc": warm_auc,
                    "fit_sec": fit_sec,
                    "onnx_p95_ms": bench["onnx_single_p95_ms"],
                }
            )
            mlflow.log_artifact(str(onnx_tmp), artifact_path="onnx")
            run_id = run.info.run_id

        results[name] = {
            "mlflow_run_id": run_id,
            "roc_auc": round(auc, 5),
            "pr_auc": round(pr_auc, 5),
            "f1_top20": round(f1, 5),
            "warm_user_auc": round(warm_auc, 5),
            "cold_user_auc": round(cold_auc, 5),
            "cold_ctr_lift_pct": cold_ctr["ctr_lift_pct"],
            **ctr,
            "onnx_max_diff": max_diff,
            "onnx_size_kb": round(onnx_tmp.stat().st_size / 1024.0, 2),
            "fit_sec": round(fit_sec, 3),
            "bench": bench,
        }
        if auc > best_auc:
            best_auc = auc
            best_name = name
            best_model = pipe
            best_run_id = run_id

    # Сохраняем выбранную модель как production reco_ranker.onnx
    prod_onnx = MODELS_DIR / "reco_ranker.onnx"
    prod_onnx.write_bytes((MODELS_DIR / f"{best_name}.onnx").read_bytes())

    # Референсные квантили признаков для мониторинга PSI-дрейфа
    ref_quantiles = {}
    for col in ["price", "hour", "u_views", "p_cart_rate", "price_ratio", "session_velocity"]:
        arr = test_df[col].to_numpy(dtype=np.float64)
        ref_quantiles[col] = [round(float(q), 6) for q in np.quantile(arr, np.linspace(0, 1, 11))]

    # Сохраняем референсную выборку для Evidently (2000 строк)
    ref_sample_path = MODELS_DIR / "reference_sample.parquet"
    test_df[PARQUET_FEATURE_COLUMNS].head(2000).to_parquet(ref_sample_path, index=False)

    meta = {
        "model_version": f"reco_ranker:{best_name}",
        "best_model": best_name,
        "mlflow_run_id": best_run_id,
        "feature_names": PARQUET_FEATURE_COLUMNS,
        "global_cart_rate": seed_meta["global_cart_rate"],
        "prior_views": seed_meta["prior_views"],
        "cold_user_share_test": round(float(cold_mask.mean()), 4),
        "heuristic_baseline": {"roc_auc": round(heur_auc, 5), **heur_ctr},
        "candidates": results,
        "reference_quantiles": ref_quantiles,
    }
    (MODELS_DIR / "model_meta.json").write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(meta, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
