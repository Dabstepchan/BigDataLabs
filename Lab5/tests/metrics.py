"""Вывод фиксированных метрик ЛР-5 в стандартном формате задания."""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RES_PATH = ROOT / "work" / "test_results.json"


def main() -> None:
    if not RES_PATH.exists():
        raise FileNotFoundError(
            f"Файл {RES_PATH} не найден. Сначала выполните: python tests/check_requirements.py"
        )
    data = json.loads(RES_PATH.read_text(encoding="utf-8"))
    required_latency = int(data["required_p95_latency_ms"])
    measured_p95 = float(data["latency"]["normal"]["e2e_p95_ms"])
    measured_p99 = float(data["latency"]["normal"]["e2e_p99_ms"])
    late_data_handled = int(data["late_and_dlq"]["late_handled"])
    checkpoint_duration = float(data["fault_tolerance"]["last_checkpoint_duration_sec"])
    data_drift_score = float(data["drift"]["drifted_x3_5"]["max_psi"])

    print("## METRICS ##")
    print(f"REQUIRED_LATENCY={required_latency}")
    print(f"MEASURED_P95_LATENCY={measured_p95:.2f}")
    print(f"MEASURED_P99_LATENCY={measured_p99:.2f}")
    print(f"LATE_DATA_HANDLED={late_data_handled}")
    print(f"CHECKPOINT_DURATION_SEC={checkpoint_duration:.4f}")
    print(f"DATA_DRIFT_SCORE={data_drift_score:.4f}")


if __name__ == "__main__":
    main()
