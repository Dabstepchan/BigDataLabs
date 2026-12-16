"""Единая логика расчёта признаков для offline-обучения и online-инференса.

Использование одной функции в batch-подготовке, Model Server и Spark Structured Streaming
исключает расхождение признаков (train/serve skew).
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Mapping

import numpy as np

FEATURE_NAMES: list[str] = [
    "price",
    "hour",
    "u_views",
    "u_carts",
    "u_avg_price",
    "u_cart_rate",
    "p_views",
    "p_carts_rate",
    "price_ratio",
    "session_velocity",
]

# Соответствие колонок в parquet (из prepare_data.py) именам фич модели
PARQUET_FEATURE_COLUMNS: list[str] = [
    "price",
    "hour",
    "u_views",
    "u_carts",
    "u_avg_price",
    "u_cart_rate",
    "p_views",
    "p_cart_rate",
    "price_ratio",
    "session_velocity",
]


def extract_hour(event: Mapping[str, Any]) -> float:
    if "hour" in event and event["hour"] is not None:
        return float(event["hour"])
    for key in ("orig_event_time", "event_time"):
        raw = event.get(key)
        if raw is None:
            continue
        if isinstance(raw, (int, float)):
            dt = datetime.fromtimestamp(float(raw) / 1000.0 if float(raw) > 1e11 else float(raw), tz=timezone.utc)
            return float(dt.hour)
        if isinstance(raw, str):
            text = raw.replace(" UTC", "").replace("Z", "+00:00")
            try:
                return float(datetime.fromisoformat(text).hour)
            except ValueError:
                pass
    return 12.0


def build_feature_vector(
    event: Mapping[str, Any],
    user_feat: Mapping[str, Any] | None,
    prod_feat: Mapping[str, Any] | None,
    session_velocity: float = 1.0,
    global_cart_rate: float = 0.025,
    prior_views: float = 20.0,
) -> tuple[np.ndarray, bool, bool]:
    """Строит вектор из 10 float32-признаков с обработкой холодного старта.

    Возвращает кортеж (vector_float32, is_cold_user, is_cold_product).
    """
    price = float(event.get("price", 0.0))
    hour = extract_hour(event)

    is_cold_user = not user_feat
    if user_feat:
        u_views = float(user_feat.get("u_views", 0.0))
        u_carts = float(user_feat.get("u_carts", 0.0))
        u_avg_raw = float(user_feat.get("u_avg_price", 0.0))
    else:
        u_views = 0.0
        u_carts = 0.0
        u_avg_raw = 0.0

    u_avg_price = price if (is_cold_user or u_avg_raw <= 0.0) else u_avg_raw
    u_cart_rate = (u_carts + global_cart_rate) / (u_views + 1.0)
    price_ratio = 1.0 if (is_cold_user or u_avg_raw <= 0.0) else price / max(u_avg_raw, 1.0)

    is_cold_product = not prod_feat
    if prod_feat:
        p_views = float(prod_feat.get("p_views", 0.0))
        p_carts = float(prod_feat.get("p_carts", 0.0))
    else:
        p_views = 0.0
        p_carts = 0.0
    p_cart_rate = (p_carts + prior_views * global_cart_rate) / (p_views + prior_views)

    vel = max(float(session_velocity), 1.0)

    vec = np.array(
        [
            price,
            hour,
            u_views,
            u_carts,
            u_avg_price,
            u_cart_rate,
            p_views,
            p_cart_rate,
            price_ratio,
            vel,
        ],
        dtype=np.float32,
    )
    return vec, is_cold_user, is_cold_product


def build_feature_dict(
    event: Mapping[str, Any],
    user_feat: Mapping[str, Any] | None,
    prod_feat: Mapping[str, Any] | None,
    session_velocity: float = 1.0,
    global_cart_rate: float = 0.025,
    prior_views: float = 20.0,
) -> dict[str, float]:
    vec, _, _ = build_feature_vector(
        event=event,
        user_feat=user_feat,
        prod_feat=prod_feat,
        session_velocity=session_velocity,
        global_cart_rate=global_cart_rate,
        prior_views=prior_views,
    )
    return {name: float(val) for name, val in zip(PARQUET_FEATURE_COLUMNS, vec)}
