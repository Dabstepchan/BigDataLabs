"""Мониторинг data drift (PSI + Evidently) для потоковой рекомендательной системы."""
from __future__ import annotations

import json
import os
from pathlib import Path

import numpy as np
import pandas as pd
import requests

ROOT = Path(__file__).resolve().parent.parent
MODELS_DIR = ROOT / "model_server" / "models"
WORK_DIR = ROOT / "work"


def compute_psi(expected: np.ndarray, actual: np.ndarray, bins: int = 10) -> float:
    expected = np.asarray(expected, dtype=np.float64)
    actual = np.asarray(actual, dtype=np.float64)
    breakpoints = np.quantile(expected, np.linspace(0.0, 1.0, bins + 1))
    breakpoints = np.unique(breakpoints)
    if len(breakpoints) < 3:
        return 0.0
    breakpoints[0] = -np.inf
    breakpoints[-1] = np.inf
    e = np.histogram(expected, breakpoints)[0] / max(len(expected), 1)
    a = np.histogram(actual, breakpoints)[0] / max(len(actual), 1)
    e = np.clip(e, 1e-6, None)
    a = np.clip(a, 1e-6, None)
    return float(np.sum((a - e) * np.log(a / e)))


def run_drift_check(
    current_prices: np.ndarray,
    model_server_url: str = "http://localhost:8000",
    save_html: bool = True,
) -> dict:
    ref_df = pd.read_parquet(MODELS_DIR / "reference_sample.parquet")
    cur_df = ref_df.iloc[: len(current_prices)].copy()
    cur_df["price"] = current_prices[: len(cur_df)]
    cur_df["price_ratio"] = cur_df["price"] / np.maximum(cur_df["u_avg_price"], 1.0)

    psi_by_feat = {}
    for col in ["price", "price_ratio", "hour", "p_cart_rate"]:
        psi_by_feat[col] = round(compute_psi(ref_df[col].to_numpy(), cur_df[col].to_numpy()), 4)
    max_psi = max(psi_by_feat.values())

    evidently_summary = {"available": False}
    try:
        from evidently import Report
        from evidently.presets import DataDriftPreset

        report = Report(metrics=[DataDriftPreset()])
        snapshot = report.run(reference_data=ref_df[["price", "price_ratio", "hour", "p_cart_rate"]],
                              current_data=cur_df[["price", "price_ratio", "hour", "p_cart_rate"]])
        if save_html:
            WORK_DIR.mkdir(parents=True, exist_ok=True)
            snapshot.save_html(str(WORK_DIR / "drift_report.html"))
        rep_dict = snapshot.dict()
        evidently_summary = {"available": True, "metrics_count": len(rep_dict.get("metrics", []))}
    except Exception as exc:
        evidently_summary = {"available": False, "note": str(exc)}

    try:
        requests.post(
            f"{model_server_url}/metrics/report",
            json={"drift_psi": psi_by_feat, "drift_score": max_psi},
            timeout=2.0,
        )
    except Exception:
        pass

    return {
        "psi_by_feature": psi_by_feat,
        "max_psi": max_psi,
        "drift_detected": max_psi > 0.2,
        "evidently": evidently_summary,
    }


if __name__ == "__main__":
    ref = pd.read_parquet(MODELS_DIR / "reference_sample.parquet")
    normal_res = run_drift_check(ref["price"].to_numpy()[:1000], save_html=False)
    drifted_res = run_drift_check((ref["price"].to_numpy()[:1000]) * 3.5, save_html=True)
    print(json.dumps({"normal": normal_res, "drifted_x3_5": drifted_res}, indent=2, ensure_ascii=False))
