"""Генератор потоковой нагрузки на основе реальных событий E-commerce Clickstream (2019-10-05).

Режимы:
  - steady: фоновый поток при запуске docker-compose up (с редкими late/DLQ событиями для дашбордов)
  - burst: фиксированное число событий с заданной скоростью (normal / peak 2x)
  - late: отправка нормальных и опоздавших событий (сдвиг event_time на -6 минут)
  - drift: поток со сдвинутой ценой (x3.5) для проверки детекции дрейфа PSI
"""
from __future__ import annotations

import argparse
import json
import os
import random
import time
from pathlib import Path

from kafka import KafkaProducer

DATA_FILE = Path(os.environ.get("STREAM_DATA_FILE", "/app/data/stream_events.jsonl"))
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "redpanda:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "clickstream-events")


def load_template_events(path: Path) -> list[dict]:
    rows = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def make_producer(brokers: str) -> KafkaProducer:
    for attempt in range(30):
        try:
            return KafkaProducer(
                bootstrap_servers=brokers.split(","),
                acks=1,
                linger_ms=2,
                batch_size=16384,
                value_serializer=lambda v: v.encode("utf-8") if isinstance(v, str) else json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: str(k).encode("utf-8") if k is not None else None,
            )
        except Exception:
            if attempt == 29:
                raise
            time.sleep(1.5)
    raise RuntimeError("Kafka broker unavailable")


def build_live_event(tpl: dict, seq: int, prefix: str = "live", late_sec: float = 0.0, price_mult: float = 1.0) -> dict:
    now_ms = int(time.time() * 1000)
    ev_time_ms = now_ms - int(late_sec * 1000)
    return {
        "event_id": f"{prefix}-{now_ms}-{seq}",
        "user_id": int(tpl["user_id"]),
        "product_id": int(tpl["product_id"]),
        "event_type": tpl["event_type"],
        "price": round(float(tpl["price"]) * price_mult, 2),
        "event_time_ms": ev_time_ms,
        "sent_ts_ms": now_ms,
        "user_session": tpl["user_session"],
        "category_code": tpl.get("category_code", "unknown"),
        "brand": tpl.get("brand", "unknown"),
    }


def run_steady(brokers: str, topic: str, rate_eps: float) -> None:
    events = load_template_events(DATA_FILE)
    producer = make_producer(brokers)
    interval = 1.0 / max(rate_eps, 0.5)
    seq = 0
    rng = random.Random(42)
    print(f"Steady load generator started: rate={rate_eps} eps, templates={len(events)}, topic={topic}", flush=True)
    while True:
        t0 = time.perf_counter()
        tpl = events[seq % len(events)]
        # Каждое 200-е событие — битое для проверки DLQ
        if seq > 0 and seq % 200 == 0:
            bad = json.dumps({"event_id": f"bad-{seq}", "user_id": tpl["user_id"], "price": -10.0, "event_type": "broken"})
            producer.send(topic, key=str(tpl["user_id"]), value=bad)
        # Каждое 120-е событие — опоздавшее на 6 минут для проверки side output
        elif seq > 0 and seq % 120 == 0:
            ev = build_live_event(tpl, seq, prefix="steady-late", late_sec=360.0)
            producer.send(topic, key=str(ev["user_id"]), value=ev)
        else:
            ev = build_live_event(tpl, seq, prefix="steady", late_sec=rng.uniform(0.0, 1.0))
            producer.send(topic, key=str(ev["user_id"]), value=ev)
        seq += 1
        if seq % 100 == 0:
            producer.flush(timeout=2)
        sleep_s = interval - (time.perf_counter() - t0)
        if sleep_s > 0:
            time.sleep(sleep_s)


def run_burst(brokers: str, topic: str, count: int, rate_eps: float, prefix: str, price_mult: float) -> None:
    events = load_template_events(DATA_FILE)
    producer = make_producer(brokers)
    interval = 1.0 / max(rate_eps, 1.0)
    t_start = time.perf_counter()
    for i in range(count):
        t0 = time.perf_counter()
        ev = build_live_event(events[i % len(events)], i, prefix=prefix, price_mult=price_mult)
        producer.send(topic, key=str(ev["user_id"]), value=ev)
        sleep_s = interval - (time.perf_counter() - t0)
        if sleep_s > 0:
            time.sleep(sleep_s)
    producer.flush(timeout=10)
    elapsed = time.perf_counter() - t_start
    print(f"Burst done: sent={count}, elapsed={elapsed:.2f}s, actual_rate={count/max(elapsed,1e-3):.1f} eps", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", default=os.environ.get("GEN_MODE", "steady"), choices=["steady", "burst", "drift"])
    parser.add_argument("--rate", type=float, default=float(os.environ.get("RATE_EPS", "10")))
    parser.add_argument("--count", type=int, default=int(os.environ.get("BURST_COUNT", "500")))
    parser.add_argument("--brokers", default=BOOTSTRAP)
    parser.add_argument("--topic", default=TOPIC)
    args = parser.parse_args()

    if args.mode == "steady":
        run_steady(args.brokers, args.topic, args.rate)
    elif args.mode == "burst":
        run_burst(args.brokers, args.topic, args.count, args.rate, prefix="burst", price_mult=1.0)
    elif args.mode == "drift":
        run_burst(args.brokers, args.topic, args.count, args.rate, prefix="drift", price_mult=3.5)


if __name__ == "__main__":
    main()
