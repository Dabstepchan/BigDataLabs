"""Часть 4.7: расчёт PSI между референсным и сдвинутым окном потока."""
from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from monitoring.drift_monitor import compute_psi  # noqa: E402


def main() -> None:
    ref = pd.read_parquet(ROOT / "model_server" / "models" / "reference_sample.parquet")
    expected = ref["price"].to_numpy(dtype=np.float64)
    normal_window = expected[:1000]
    drifted_window = expected[:1000] * 3.5

    psi_normal = compute_psi(expected, normal_window)
    psi_drifted = compute_psi(expected, drifted_window)
    res = {
        "psi_normal": round(psi_normal, 4),
        "psi_drifted_x3_5": round(psi_drifted, 4),
        "threshold": 0.2,
        "alert_triggered_on_drift": psi_drifted > 0.2,
    }
    print(json.dumps(res, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
