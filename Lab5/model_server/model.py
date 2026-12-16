"""Online ML Model Server для потоковой рекомендательной системы (вариант 5).

Особенности:
  - ONNX Runtime (single-threaded intra/inter=1 для минимального и стабильного p95)
  - Online Feature Store на Redis + локальный TTL-кэш поверх Redis (отключаемый для замеров)
  - Обработка холодного старта пользователей и товаров (априорные оценки + топ-каталог)
  - Одиночный (/predict) и пакетный (/predict_batch) инференс
  - Экспорт метрик Prometheus (/metrics), включая lag/drift/late/e2e-задержки
"""
from __future__ import annotations

import json
import os
import threading
import time
from collections import OrderedDict
from pathlib import Path
from typing import Any

import numpy as np
import onnxruntime as ort
import redis
from fastapi import FastAPI, HTTPException, Response
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)
from pydantic import BaseModel, Field

from shared.features import build_feature_vector

APP_DIR = Path(__file__).resolve().parent
MODEL_PATH = Path(os.environ.get("MODEL_PATH", str(APP_DIR / "models" / "reco_ranker.onnx")))
META_PATH = Path(os.environ.get("META_PATH", str(APP_DIR / "models" / "model_meta.json")))
SEED_PATH = Path(os.environ.get("SEED_PATH", str(APP_DIR / "data" / "seed_features.json")))

REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT = int(os.environ.get("REDIS_PORT", "6379"))
CACHE_ENABLED_DEFAULT = os.environ.get("CACHE_ENABLED", "1") == "1"
CACHE_TTL_SEC = float(os.environ.get("CACHE_TTL_SEC", "60.0"))
CACHE_MAX_ITEMS = int(os.environ.get("CACHE_MAX_ITEMS", "10000"))

# Prometheus metrics
REQ_TOTAL = Counter("model_requests_total", "Total inference requests", ["endpoint", "status"])
REQ_ERRORS = Counter("model_errors_total", "Total inference errors", ["endpoint"])
COLD_START_TOTAL = Counter("model_cold_start_total", "Cold-start inference requests", ["entity"])
INFER_LATENCY = Histogram(
    "model_inference_latency_ms",
    "Model server inference latency in ms",
    ["mode"],
    buckets=[0.2, 0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 40.0, 75.0, 100.0, 250.0],
)
E2E_LATENCY = Histogram(
    "streaming_e2e_latency_ms",
    "End-to-end streaming pipeline latency in ms",
    buckets=[1.0, 5.0, 10.0, 20.0, 35.0, 50.0, 75.0, 100.0, 200.0, 500.0, 1000.0],
)
E2E_P95_GAUGE = Gauge("streaming_e2e_p95_ms", "Latest measured end-to-end p95 latency in ms")
E2E_P50_GAUGE = Gauge("streaming_e2e_p50_ms", "Latest measured end-to-end p50 latency in ms")
E2E_P99_GAUGE = Gauge("streaming_e2e_p99_ms", "Latest measured end-to-end p99 latency in ms")
LATE_EVENTS_TOTAL = Counter("streaming_late_events_total", "Total late-arriving events routed to side output")
LATE_RATIO_GAUGE = Gauge("streaming_late_data_ratio", "Share of late-arriving events")
DLQ_EVENTS_TOTAL = Counter("streaming_dlq_events_total", "Total invalid events routed to DLQ")
DRIFT_PSI_GAUGE = Gauge("data_drift_psi", "Current PSI data drift score", ["feature"])
DRIFT_SCORE_GAUGE = Gauge("data_drift_score", "Overall data drift score (max PSI)")
KAFKA_LAG_GAUGE = Gauge("kafka_consumergroup_lag", "Consumer group lag in messages", ["consumergroup"])
CHECKPOINT_DUR_GAUGE = Gauge("pipeline_checkpoint_duration_sec", "Last Flink checkpoint duration in seconds")
STATE_SIZE_GAUGE = Gauge("pipeline_state_bytes", "Approximate streaming state size in bytes")


class TTLCache:
    def __init__(self, max_items: int, ttl_sec: float) -> None:
        self.max_items = max_items
        self.ttl_sec = ttl_sec
        self._data: OrderedDict[str, tuple[float, dict[str, Any] | None]] = OrderedDict()
        self._lock = threading.Lock()

    def get(self, key: str) -> tuple[bool, dict[str, Any] | None]:
        now = time.monotonic()
        with self._lock:
            entry = self._data.get(key)
            if entry is None:
                return False, None
            ts, val = entry
            if now - ts > self.ttl_sec:
                self._data.pop(key, None)
                return False, None
            self._data.move_to_end(key)
            return True, val

    def set(self, key: str, val: dict[str, Any] | None) -> None:
        now = time.monotonic()
        with self._lock:
            self._data[key] = (now, val)
            self._data.move_to_end(key)
            while len(self._data) > self.max_items:
                self._data.popitem(last=False)

    def clear(self) -> None:
        with self._lock:
            self._data.clear()


class PredictEvent(BaseModel):
    event_id: str = "ev-0"
    user_id: int
    product_id: int
    price: float = Field(gt=0)
    hour: float | None = None
    event_time: Any | None = None
    orig_event_time: str | None = None
    session_velocity: float = 1.0
    use_cache: bool | None = None
    include_top_k: bool = False


class BatchPredictRequest(BaseModel):
    items: list[PredictEvent]
    use_cache: bool | None = None


class MetricReport(BaseModel):
    e2e_latencies_ms: list[float] | None = None
    e2e_p50_ms: float | None = None
    e2e_p95_ms: float | None = None
    e2e_p99_ms: float | None = None
    late_events_inc: int = 0
    late_data_ratio: float | None = None
    dlq_events_inc: int = 0
    drift_psi: dict[str, float] | None = None
    drift_score: float | None = None
    kafka_lag: int | None = None
    consumergroup: str = "flink-reco-streaming"
    checkpoint_duration_sec: float | None = None
    state_bytes: float | None = None


app = FastAPI(title="BigData Lab 5 ONNX Recommendation Model Server")

# Global state initialized at startup
_meta: dict[str, Any] = {}
_ort_session: ort.InferenceSession | None = None
_ort_input_name: str = "input"
_redis: redis.Redis | None = None
_cache = TTLCache(CACHE_MAX_ITEMS, CACHE_TTL_SEC)
_top_products: list[dict[str, Any]] = []
_global_cart_rate: float = 0.020262
_prior_views: float = 20.0


def _ensure_redis_seeded(r: redis.Redis) -> None:
    try:
        if not r.exists("meta:priors") and SEED_PATH.exists():
            seed = json.loads(SEED_PATH.read_text(encoding="utf-8"))
            pipe = r.pipeline(transaction=False)
            pipe.hset(
                "meta:priors",
                mapping={
                    "global_cart_rate": str(seed["meta"]["global_cart_rate"]),
                    "global_avg_price": str(seed["meta"]["global_avg_price"]),
                    "prior_views": str(seed["meta"]["prior_views"]),
                },
            )
            for uid, feats in seed["users"].items():
                pipe.hset(f"user:{uid}", mapping={k: str(v) for k, v in feats.items()})
            for pid, feats in seed["products"].items():
                pipe.hset(f"product:{pid}", mapping={k: str(v) for k, v in feats.items()})
            pipe.set("catalog:top_products", json.dumps(seed["top_products"], ensure_ascii=False))
            pipe.execute()
    except Exception:
        pass


@app.on_event("startup")
def startup() -> None:
    global _meta, _ort_session, _ort_input_name, _redis, _top_products, _global_cart_rate, _prior_views
    if META_PATH.exists():
        _meta = json.loads(META_PATH.read_text(encoding="utf-8"))
        _global_cart_rate = float(_meta.get("global_cart_rate", _global_cart_rate))
        _prior_views = float(_meta.get("prior_views", _prior_views))

    opts = ort.SessionOptions()
    opts.intra_op_num_threads = 1
    opts.inter_op_num_threads = 1
    opts.graph_optimization_level = ort.GraphOptimizationLevel.ORT_ENABLE_ALL
    _ort_session = ort.InferenceSession(str(MODEL_PATH), sess_options=opts, providers=["CPUExecutionProvider"])
    _ort_input_name = _ort_session.get_inputs()[0].name
    # Прогрев ONNX-сессии
    _ort_session.run(None, {_ort_input_name: np.zeros((1, 10), dtype=np.float32)})

    pool = redis.ConnectionPool(
        host=REDIS_HOST,
        port=REDIS_PORT,
        max_connections=32,
        socket_timeout=0.5,
        socket_connect_timeout=0.5,
        decode_responses=True,
    )
    _redis = redis.Redis(connection_pool=pool)
    _ensure_redis_seeded(_redis)

    try:
        raw_top = _redis.get("catalog:top_products")
        if raw_top:
            _top_products = json.loads(raw_top)[:5]
    except Exception:
        if SEED_PATH.exists():
            _top_products = json.loads(SEED_PATH.read_text(encoding="utf-8")).get("top_products", [])[:5]

    # Инициализируем базовые метрики нулями, чтобы графики Grafana не пустовали на старте
    DRIFT_SCORE_GAUGE.set(0.0)
    LATE_RATIO_GAUGE.set(0.0)
    KAFKA_LAG_GAUGE.labels(consumergroup="flink-reco-streaming").set(0)


def _fetch_entity(key: str, use_cache: bool) -> dict[str, Any] | None:
    if use_cache:
        hit, val = _cache.get(key)
        if hit:
            return val
    val: dict[str, Any] | None = None
    if _redis is not None:
        try:
            raw = _redis.hgetall(key)
            if raw:
                val = raw
        except Exception:
            val = None
    if use_cache:
        _cache.set(key, val)
    return val


def _fetch_batch_entities(keys: list[str], use_cache: bool) -> dict[str, dict[str, Any] | None]:
    out: dict[str, dict[str, Any] | None] = {}
    missing: list[str] = []
    for k in set(keys):
        if use_cache:
            hit, val = _cache.get(k)
            if hit:
                out[k] = val
                continue
        missing.append(k)

    if missing and _redis is not None:
        try:
            pipe = _redis.pipeline(transaction=False)
            for k in missing:
                pipe.hgetall(k)
            vals = pipe.execute()
            for k, raw in zip(missing, vals):
                v = raw if raw else None
                out[k] = v
                if use_cache:
                    _cache.set(k, v)
        except Exception:
            for k in missing:
                out[k] = None
    else:
        for k in missing:
            out[k] = None
    return out


@app.get("/health")
def health() -> dict[str, Any]:
    redis_ok = False
    if _redis is not None:
        try:
            redis_ok = bool(_redis.ping())
        except Exception:
            redis_ok = False
    return {
        "status": "ok" if (_ort_session is not None and redis_ok) else "degraded",
        "model_version": _meta.get("model_version", "reco_ranker:v1"),
        "mlflow_run_id": _meta.get("mlflow_run_id"),
        "redis_ok": redis_ok,
        "cache_enabled": CACHE_ENABLED_DEFAULT,
    }


@app.post("/predict")
def predict(ev: PredictEvent) -> dict[str, Any]:
    t0 = time.perf_counter()
    use_cache = CACHE_ENABLED_DEFAULT if ev.use_cache is None else ev.use_cache
    try:
        u_feat = _fetch_entity(f"user:{ev.user_id}", use_cache)
        p_feat = _fetch_entity(f"product:{ev.product_id}", use_cache)
        vec, is_cold_u, is_cold_p = build_feature_vector(
            event=ev.model_dump(),
            user_feat=u_feat,
            prod_feat=p_feat,
            session_velocity=ev.session_velocity,
            global_cart_rate=_global_cart_rate,
            prior_views=_prior_views,
        )
        assert _ort_session is not None
        probs = _ort_session.run(None, {_ort_input_name: vec.reshape(1, -1)})[1]
        score = float(probs[0, 1])

        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        mode = "single_cached" if use_cache else "single_nocache"
        INFER_LATENCY.labels(mode=mode).observe(elapsed_ms)
        REQ_TOTAL.labels(endpoint="predict", status="ok").inc()
        if is_cold_u:
            COLD_START_TOTAL.labels(entity="user").inc()
        if is_cold_p:
            COLD_START_TOTAL.labels(entity="product").inc()

        resp: dict[str, Any] = {
            "event_id": ev.event_id,
            "user_id": ev.user_id,
            "product_id": ev.product_id,
            "score": round(score, 6),
            "model_version": _meta.get("model_version", "reco_ranker:v1"),
            "is_cold_user": is_cold_u,
            "is_cold_product": is_cold_p,
            "inference_ms": round(elapsed_ms, 4),
        }
        if ev.include_top_k and is_cold_u:
            resp["fallback_top_products"] = [p["product_id"] for p in _top_products[:3]]
        return resp
    except Exception as exc:
        REQ_ERRORS.labels(endpoint="predict").inc()
        REQ_TOTAL.labels(endpoint="predict", status="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/predict_batch")
def predict_batch(req: BatchPredictRequest) -> dict[str, Any]:
    if not req.items:
        return {"predictions": [], "batch_inference_ms": 0.0, "model_version": _meta.get("model_version", "reco_ranker:v1")}

    t0 = time.perf_counter()
    use_cache = CACHE_ENABLED_DEFAULT if req.use_cache is None else req.use_cache
    try:
        keys = []
        for ev in req.items:
            keys.append(f"user:{ev.user_id}")
            keys.append(f"product:{ev.product_id}")
        feat_map = _fetch_batch_entities(keys, use_cache)

        n = len(req.items)
        mat = np.empty((n, 10), dtype=np.float32)
        cold_flags: list[tuple[bool, bool]] = []
        for i, ev in enumerate(req.items):
            vec, cu, cp = build_feature_vector(
                event=ev.model_dump(),
                user_feat=feat_map.get(f"user:{ev.user_id}"),
                prod_feat=feat_map.get(f"product:{ev.product_id}"),
                session_velocity=ev.session_velocity,
                global_cart_rate=_global_cart_rate,
                prior_views=_prior_views,
            )
            mat[i] = vec
            cold_flags.append((cu, cp))

        assert _ort_session is not None
        probs = _ort_session.run(None, {_ort_input_name: mat})[1][:, 1]
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        per_item_ms = elapsed_ms / n
        INFER_LATENCY.labels(mode="batch").observe(elapsed_ms)
        REQ_TOTAL.labels(endpoint="predict_batch", status="ok").inc(n)

        preds = []
        for ev, sc, (cu, cp) in zip(req.items, probs, cold_flags):
            if cu:
                COLD_START_TOTAL.labels(entity="user").inc()
            if cp:
                COLD_START_TOTAL.labels(entity="product").inc()
            preds.append(
                {
                    "event_id": ev.event_id,
                    "user_id": ev.user_id,
                    "product_id": ev.product_id,
                    "score": round(float(sc), 6),
                    "model_version": _meta.get("model_version", "reco_ranker:v1"),
                    "is_cold_user": cu,
                    "is_cold_product": cp,
                    "inference_ms": round(per_item_ms, 4),
                }
            )
        return {
            "predictions": preds,
            "batch_size": n,
            "batch_inference_ms": round(elapsed_ms, 4),
            "model_version": _meta.get("model_version", "reco_ranker:v1"),
        }
    except Exception as exc:
        REQ_ERRORS.labels(endpoint="predict_batch").inc()
        REQ_TOTAL.labels(endpoint="predict_batch", status="error").inc()
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/metrics/report")
def report_metrics(rep: MetricReport) -> dict[str, str]:
    if rep.e2e_latencies_ms:
        for v in rep.e2e_latencies_ms:
            E2E_LATENCY.observe(v)
    if rep.e2e_p50_ms is not None:
        E2E_P50_GAUGE.set(rep.e2e_p50_ms)
    if rep.e2e_p95_ms is not None:
        E2E_P95_GAUGE.set(rep.e2e_p95_ms)
    if rep.e2e_p99_ms is not None:
        E2E_P99_GAUGE.set(rep.e2e_p99_ms)
    if rep.late_events_inc > 0:
        LATE_EVENTS_TOTAL.inc(rep.late_events_inc)
    if rep.late_data_ratio is not None:
        LATE_RATIO_GAUGE.set(rep.late_data_ratio)
    if rep.dlq_events_inc > 0:
        DLQ_EVENTS_TOTAL.inc(rep.dlq_events_inc)
    if rep.drift_psi:
        for feat, val in rep.drift_psi.items():
            DRIFT_PSI_GAUGE.labels(feature=feat).set(val)
    if rep.drift_score is not None:
        DRIFT_SCORE_GAUGE.set(rep.drift_score)
    if rep.kafka_lag is not None:
        KAFKA_LAG_GAUGE.labels(consumergroup=rep.consumergroup).set(rep.kafka_lag)
    if rep.checkpoint_duration_sec is not None:
        CHECKPOINT_DUR_GAUGE.set(rep.checkpoint_duration_sec)
    if rep.state_bytes is not None:
        STATE_SIZE_GAUGE.set(rep.state_bytes)
    return {"status": "recorded"}


@app.post("/cache/clear")
def clear_cache() -> dict[str, str]:
    _cache.clear()
    return {"status": "cleared"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)
