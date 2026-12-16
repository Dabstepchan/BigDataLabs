"""Часть 4.5: проверка консистентности offline и online признаков (train/serve skew).

Подаёт одни и те же сырые события в offline-расчёт и в online Redis + Model Server,
проверяя совпадение векторов признаков и предсказаний ONNX с точностью < 1e-5.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np
import onnxruntime as ort
import redis
import requests

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from shared.features import build_feature_vector  # noqa: E402

DATA_DIR = ROOT / "data"
MODELS_DIR = ROOT / "model_server" / "models"


def check_train_serve_consistency(
    redis_host: str = "localhost",
    redis_port: int = 6379,
    model_url: str = "http://localhost:8000",
    sample_size: int = 100,
) -> dict:
    seed = json.loads((DATA_DIR / "seed_features.json").read_text(encoding="utf-8"))
    meta = json.loads((MODELS_DIR / "model_meta.json").read_text(encoding="utf-8"))
    global_cart_rate = float(meta["global_cart_rate"])
    prior_views = float(meta["prior_views"])

    events = []
    with open(DATA_DIR / "stream_events.jsonl", "r", encoding="utf-8") as f:
        for line in f:
            if len(events) >= sample_size:
                break
            events.append(json.loads(line))

    r = redis.Redis(host=redis_host, port=redis_port, decode_responses=True)
    sess = ort.InferenceSession(str(MODELS_DIR / "reco_ranker.onnx"), providers=["CPUExecutionProvider"])
    inp_name = sess.get_inputs()[0].name

    max_feat_diff = 0.0
    max_score_diff = 0.0
    cold_users = 0

    for ev in events:
        uid = str(ev["user_id"])
        pid = str(ev["product_id"])

        # Offline расчёт из seed_features.json (источник offline-снимка)
        off_vec, cu_off, _ = build_feature_vector(
            event=ev,
            user_feat=seed["users"].get(uid),
            prod_feat=seed["products"].get(pid),
            session_velocity=1.0,
            global_cart_rate=global_cart_rate,
            prior_views=prior_views,
        )
        off_score = float(sess.run(None, {inp_name: off_vec.reshape(1, -1)})[1][0, 1])

        # Online расчёт через Redis Feature Store
        u_online = r.hgetall(f"user:{uid}") or None
        p_online = r.hgetall(f"product:{pid}") or None
        on_vec, cu_on, _ = build_feature_vector(
            event=ev,
            user_feat=u_online,
            prod_feat=p_online,
            session_velocity=1.0,
            global_cart_rate=global_cart_rate,
            prior_views=prior_views,
        )
        assert cu_off == cu_on, f"Cold-user mismatch for user_id={uid}"
        if cu_off:
            cold_users += 1

        feat_diff = float(np.max(np.abs(off_vec - on_vec)))
        max_feat_diff = max(max_feat_diff, feat_diff)

        # Online скор через HTTP API Model Server
        resp = requests.post(
            f"{model_url}/predict",
            json={
                "event_id": ev["event_id"],
                "user_id": ev["user_id"],
                "product_id": ev["product_id"],
                "price": ev["price"],
                "orig_event_time": ev["orig_event_time"],
                "session_velocity": 1.0,
            },
            timeout=5.0,
        )
        resp.raise_for_status()
        on_score = float(resp.json()["score"])
        max_score_diff = max(max_score_diff, abs(off_score - on_score))

    assert max_feat_diff < 1e-5, f"Train/serve feature skew detected: {max_feat_diff}"
    assert max_score_diff < 1e-4, f"Train/serve score skew detected: {max_score_diff}"

    res = {
        "checked_events": len(events),
        "cold_users_checked": cold_users,
        "max_feature_abs_diff": max_feat_diff,
        "max_score_abs_diff": round(max_score_diff, 8),
        "parity_passed": True,
    }
    print(json.dumps(res, indent=2, ensure_ascii=False))
    return res


if __name__ == "__main__":
    check_train_serve_consistency()
