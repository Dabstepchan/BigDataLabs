"""Тестирование задержек (Часть 3, 7, 8):
  - сравнение Model Server до и после оптимизаций (без кэша vs с кэшем vs батчинг);
  - end-to-end задержка потока Redpanda -> Flink -> Model Server -> Redpanda
    при нормальной и пиковой (2x) нагрузке;
  - проверка уникального требования варианта 5: p95 < 75 мс.
"""
from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path

import numpy as np
import requests
from kafka import KafkaConsumer, KafkaProducer

ROOT = Path(__file__).resolve().parent.parent
DATA_FILE = ROOT / "data" / "stream_events.jsonl"
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_HOST", "localhost:19092")
MODEL_URL = os.environ.get("MODEL_SERVER_URL_HOST", "http://localhost:8000")
REQUIRED_P95_MS = 75.0


def load_sample(n: int = 1000) -> list[dict]:
    rows = []
    with open(DATA_FILE, "r", encoding="utf-8") as f:
        for line in f:
            if len(rows) >= n:
                break
            rows.append(json.loads(line))
    return rows


def benchmark_model_server(n_requests: int = 300) -> dict:
    sample = load_sample(n_requests)
    sess = requests.Session()

    # 1. До оптимизации: одиночные запросы без кэша (прямой поход в Redis на каждый запрос)
    sess.post(f"{MODEL_URL}/cache/clear", timeout=5)
    t_nocache = []
    for ev in sample[:150]:
        t0 = time.perf_counter()
        r = sess.post(
            f"{MODEL_URL}/predict",
            json={
                "event_id": ev["event_id"],
                "user_id": ev["user_id"],
                "product_id": ev["product_id"],
                "price": ev["price"],
                "orig_event_time": ev["orig_event_time"],
                "session_velocity": 1.0,
                "use_cache": False,
            },
            timeout=5,
        )
        r.raise_for_status()
        t_nocache.append((time.perf_counter() - t0) * 1000.0)

    # 2. После оптимизации (кэш TTL + keep-alive): прогрев + замер
    for ev in sample[:60]:
        sess.post(
            f"{MODEL_URL}/predict",
            json={
                "event_id": ev["event_id"],
                "user_id": ev["user_id"],
                "product_id": ev["product_id"],
                "price": ev["price"],
                "orig_event_time": ev["orig_event_time"],
                "session_velocity": 1.0,
                "use_cache": True,
            },
            timeout=5,
        )

    t_cached = []
    for i in range(n_requests):
        ev = sample[i % 100]
        t0 = time.perf_counter()
        r = sess.post(
            f"{MODEL_URL}/predict",
            json={
                "event_id": ev["event_id"],
                "user_id": ev["user_id"],
                "product_id": ev["product_id"],
                "price": ev["price"],
                "orig_event_time": ev["orig_event_time"],
                "session_velocity": 1.0,
                "use_cache": True,
            },
            timeout=5,
        )
        r.raise_for_status()
        t_cached.append((time.perf_counter() - t0) * 1000.0)

    # 3. Пакетный инференс (batch=16) с кэшем
    batch_size = 16
    t_batch_total = []
    for start in range(0, min(len(sample), batch_size * 40), batch_size):
        chunk = sample[start : start + batch_size]
        items = [
            {
                "event_id": ev["event_id"],
                "user_id": ev["user_id"],
                "product_id": ev["product_id"],
                "price": ev["price"],
                "orig_event_time": ev["orig_event_time"],
                "session_velocity": 1.0,
            }
            for ev in chunk
        ]
        t0 = time.perf_counter()
        r = sess.post(f"{MODEL_URL}/predict_batch", json={"items": items, "use_cache": True}, timeout=5)
        r.raise_for_status()
        t_batch_total.append((time.perf_counter() - t0) * 1000.0)

    return {
        "nocache_single_p50_ms": round(float(np.percentile(t_nocache, 50)), 2),
        "nocache_single_p95_ms": round(float(np.percentile(t_nocache, 95)), 2),
        "nocache_single_p99_ms": round(float(np.percentile(t_nocache, 99)), 2),
        "nocache_rps": round(len(t_nocache) / (sum(t_nocache) / 1000.0), 1),
        "cached_single_p50_ms": round(float(np.percentile(t_cached, 50)), 2),
        "cached_single_p95_ms": round(float(np.percentile(t_cached, 95)), 2),
        "cached_single_p99_ms": round(float(np.percentile(t_cached, 99)), 2),
        "cached_rps": round(len(t_cached) / (sum(t_cached) / 1000.0), 1),
        "batch16_p50_ms": round(float(np.percentile(t_batch_total, 50)), 2),
        "batch16_p95_ms": round(float(np.percentile(t_batch_total, 95)), 2),
        "batch16_per_item_p95_ms": round(float(np.percentile(t_batch_total, 95)) / batch_size, 3),
        "batch16_rps": round((len(t_batch_total) * batch_size) / (sum(t_batch_total) / 1000.0), 1),
    }


def measure_e2e_stream_latency(
    count: int = 300,
    rate_eps: float = 50.0,
    tag: str = "normal",
    use_cache: bool = True,
) -> dict:
    sample = load_sample(max(count, 200))
    prefix = f"lat-{tag}-{int(time.time() * 1000)}"

    consumer = KafkaConsumer(
        "recommendations",
        bootstrap_servers=BOOTSTRAP.split(","),
        auto_offset_reset="latest",
        enable_auto_commit=False,
        consumer_timeout_ms=2000,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    # Привязываем позиции consumer до отправки тестовых событий
    consumer.poll(timeout_ms=500)

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP.split(","),
        acks=1,
        linger_ms=0,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8"),
    )

    sent_ts: dict[str, float] = {}
    received_e2e: list[float] = []
    flink_e2e: list[float] = []
    infer_ms: list[float] = []
    seen: set[str] = set()
    cold_count = 0
    stop_event = threading.Event()
    lock = threading.Lock()

    def _consume_loop() -> None:
        nonlocal cold_count
        while not stop_event.is_set():
            batch = consumer.poll(timeout_ms=50)
            now_perf = time.perf_counter()
            for _tp, msgs in batch.items():
                for m in msgs:
                    doc = m.value
                    eid = doc.get("event_id", "")
                    with lock:
                        if eid in sent_ts and eid not in seen:
                            seen.add(eid)
                            received_e2e.append((now_perf - sent_ts[eid]) * 1000.0)
                            flink_e2e.append(float(doc.get("e2e_latency_ms", 0.0)))
                            if float(doc.get("inference_ms", -1.0)) >= 0:
                                infer_ms.append(float(doc["inference_ms"]))
                            if doc.get("is_cold_user"):
                                cold_count += 1
                            if len(seen) >= count:
                                stop_event.set()
                                return

    t_consumer = threading.Thread(target=_consume_loop, daemon=True)
    t_consumer.start()

    interval = 1.0 / max(rate_eps, 1.0)
    t_send_start = time.perf_counter()

    for i in range(count):
        t0 = time.perf_counter()
        tpl = sample[i % len(sample)]
        ev_id = f"{prefix}-{i:04d}"
        now_ms = int(time.time() * 1000)
        with lock:
            sent_ts[ev_id] = time.perf_counter()
        msg = {
            "event_id": ev_id,
            "user_id": int(tpl["user_id"]),
            "product_id": int(tpl["product_id"]),
            "event_type": tpl["event_type"],
            "price": float(tpl["price"]),
            "event_time_ms": now_ms,
            "sent_ts_ms": now_ms,
            "user_session": tpl["user_session"],
            "use_cache": use_cache,
        }
        producer.send("clickstream-events", key=str(msg["user_id"]), value=msg)
        producer.flush()
        sleep_s = interval - (time.perf_counter() - t0)
        if sleep_s > 0:
            time.sleep(sleep_s)
    send_dur = time.perf_counter() - t_send_start

    t_consumer.join(timeout=20.0)
    stop_event.set()
    t_consumer.join(timeout=2.0)

    producer.close()
    consumer.close()

    assert len(seen) >= int(count * 0.95), f"Received only {len(seen)}/{count} recommendations for {tag}"

    # Берём внутренний Flink e2e (от sent_ts_ms до момента записи предикта) и полный producer->consumer RTT
    p50 = float(np.percentile(flink_e2e, 50))
    p95 = float(np.percentile(flink_e2e, 95))
    p99 = float(np.percentile(flink_e2e, 99))
    rtt_p50 = float(np.percentile(received_e2e, 50))
    rtt_p95 = float(np.percentile(received_e2e, 95))
    rtt_p99 = float(np.percentile(received_e2e, 99))

    # Отправляем замеры в Prometheus для дашборда Grafana
    try:
        requests.post(
            f"{MODEL_URL}/metrics/report",
            json={
                "e2e_latencies_ms": flink_e2e[:200],
                "e2e_p50_ms": round(p50, 2),
                "e2e_p95_ms": round(p95, 2),
                "e2e_p99_ms": round(p99, 2),
                "kafka_lag": max(0, count - len(seen)),
            },
            timeout=2.0,
        )
    except Exception:
        pass

    return {
        "tag": tag,
        "sent": count,
        "received": len(seen),
        "cold_users": cold_count,
        "actual_send_eps": round(count / max(send_dur, 1e-3), 1),
        "e2e_p50_ms": round(p50, 2),
        "e2e_p95_ms": round(p95, 2),
        "e2e_p99_ms": round(p99, 2),
        "roundtrip_p50_ms": round(rtt_p50, 2),
        "roundtrip_p95_ms": round(rtt_p95, 2),
        "roundtrip_p99_ms": round(rtt_p99, 2),
        "model_infer_p95_ms": round(float(np.percentile(infer_ms, 95)), 3) if infer_ms else -1.0,
        "sla_passed": p95 < REQUIRED_P95_MS,
    }


def test_latency_requirement() -> dict:
    # Прогрев потока (50 событий)
    measure_e2e_stream_latency(count=50, rate_eps=40.0, tag="warmup", use_cache=True)
    # Сравнение до/после оптимизации (кэш выкл vs кэш вкл)
    before = measure_e2e_stream_latency(count=150, rate_eps=40.0, tag="before-opt", use_cache=False)
    normal = measure_e2e_stream_latency(count=300, rate_eps=50.0, tag="normal", use_cache=True)
    peak = measure_e2e_stream_latency(count=400, rate_eps=100.0, tag="peak-2x", use_cache=True)
    assert normal["e2e_p95_ms"] < REQUIRED_P95_MS, (
        f"Normal p95={normal['e2e_p95_ms']} мс >= {REQUIRED_P95_MS} мс"
    )
    assert peak["e2e_p95_ms"] < REQUIRED_P95_MS, (
        f"Peak 2x p95={peak['e2e_p95_ms']} мс >= {REQUIRED_P95_MS} мс"
    )
    return {"before_opt": before, "normal": normal, "peak_2x": peak}


if __name__ == "__main__":
    ms = benchmark_model_server()
    e2e = test_latency_requirement()
    print(json.dumps({"model_server": ms, "e2e": e2e}, indent=2, ensure_ascii=False))
