"""Сводная автоматическая проверка всех требований ЛР-5 (вариант 5, p95 < 75 мс)."""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from monitoring.drift_monitor import run_drift_check  # noqa: E402
from spark.consistency import check_train_serve_consistency  # noqa: E402
from tests.test_fault_tolerance import test_fault_tolerance  # noqa: E402
from tests.test_late_data import test_late_data_and_dlq  # noqa: E402
from tests.test_latency import (  # noqa: E402
    REQUIRED_P95_MS,
    benchmark_model_server,
    test_latency_requirement,
)

WORK_DIR = ROOT / "work"


def run_all_checks() -> dict:
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    print("1/5: Проверка консистентности offline/online признаков (train/serve skew)...")
    consistency = check_train_serve_consistency()

    print("2/5: Бенчмарк Model Server (кэш и батчинг) и end-to-end задержки (normal + peak 2x)...")
    model_bench = benchmark_model_server()
    latency = test_latency_requirement()

    print("3/5: Проверка late-arriving данных (side output) и DLQ...")
    late_dlq = test_late_data_and_dlq()

    print("4/5: Проверка детекции дрейфа (PSI + Evidently)...")
    ref_df = pd.read_parquet(ROOT / "model_server" / "models" / "reference_sample.parquet")
    drift_normal = run_drift_check(ref_df["price"].to_numpy()[:1000], save_html=False)
    drift_shifted = run_drift_check((ref_df["price"].to_numpy()[:1000]) * 3.5, save_html=True)
    assert drift_shifted["drift_detected"], f"Drift was not detected: {drift_shifted}"

    print("5/5: Тест fault tolerance (убийство TaskManager и восстановление из checkpoint)...")
    ft = test_fault_tolerance()

    summary = {
        "variant": 5,
        "required_p95_latency_ms": REQUIRED_P95_MS,
        "consistency": consistency,
        "model_server_bench": model_bench,
        "latency": latency,
        "late_and_dlq": late_dlq,
        "drift": {"normal": drift_normal, "drifted_x3_5": drift_shifted},
        "fault_tolerance": ft,
    }
    (WORK_DIR / "test_results.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")

    # Фиксированные метрики в выводе по формату задания
    print("\n## METRICS ##")
    print(f"REQUIRED_LATENCY={int(REQUIRED_P95_MS)}")
    print(f"MEASURED_P95_LATENCY={latency['normal']['e2e_p95_ms']:.2f}")
    print(f"MEASURED_P99_LATENCY={latency['normal']['e2e_p99_ms']:.2f}")
    print(f"LATE_DATA_HANDLED={late_dlq['late_handled']}")
    print(f"CHECKPOINT_DURATION_SEC={ft['last_checkpoint_duration_sec']:.4f}")
    print(f"DATA_DRIFT_SCORE={drift_shifted['max_psi']:.4f}")
    return summary


if __name__ == "__main__":
    run_all_checks()
