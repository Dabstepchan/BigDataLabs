"""Тестирование обработки late-arriving данных (side output) и ошибок данных (DLQ)."""
from __future__ import annotations

import json
import os
import time
from pathlib import Path

import requests
from kafka import KafkaConsumer, KafkaProducer

ROOT = Path(__file__).resolve().parent.parent
DATA_FILE = ROOT / "data" / "stream_events.jsonl"
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_HOST", "localhost:19092")
MODEL_URL = os.environ.get("MODEL_SERVER_URL_HOST", "http://localhost:8000")


def test_late_data_and_dlq(n_normal: int = 100, n_late: int = 30, n_malformed: int = 10) -> dict:
    run_tag = f"late-{int(time.time() * 1000)}"
    events = []
    with open(DATA_FILE, "r", encoding="utf-8") as f:
        for line in f:
            if len(events) >= n_normal:
                break
            events.append(json.loads(line))

    late_consumer = KafkaConsumer(
        "late-events",
        bootstrap_servers=BOOTSTRAP.split(","),
        auto_offset_reset="latest",
        enable_auto_commit=False,
        consumer_timeout_ms=2000,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    dlq_consumer = KafkaConsumer(
        "dlq-events",
        bootstrap_servers=BOOTSTRAP.split(","),
        auto_offset_reset="latest",
        enable_auto_commit=False,
        consumer_timeout_ms=2000,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    late_consumer.poll(timeout_ms=500)
    dlq_consumer.poll(timeout_ms=500)

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP.split(","),
        acks=1,
        value_serializer=lambda v: v.encode("utf-8") if isinstance(v, str) else json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8"),
    )

    # 1. Продвигаем watermark по обеим партициям свежими событиями (event_time = now)
    base_now_ms = int(time.time() * 1000)
    for i in range(n_normal):
        tpl = events[i % len(events)]
        msg = {
            "event_id": f"{run_tag}-norm-{i:03d}",
            "user_id": int(tpl["user_id"]),
            "product_id": int(tpl["product_id"]),
            "event_type": tpl["event_type"],
            "price": float(tpl["price"]),
            "event_time_ms": base_now_ms + i * 50,
            "sent_ts_ms": int(time.time() * 1000),
            "user_session": tpl["user_session"],
        }
        producer.send("clickstream-events", key=str(msg["user_id"]), value=msg)
    producer.flush()
    time.sleep(2.0)

    # 2. Отправляем n_late опоздавших событий (event_time на 6 минут раньше текущего watermark)
    expected_late_ids = set()
    late_ts_ms = base_now_ms - 6 * 60 * 1000
    for i in range(n_late):
        tpl = events[i % len(events)]
        eid = f"{run_tag}-late-{i:03d}"
        expected_late_ids.add(eid)
        msg = {
            "event_id": eid,
            "user_id": int(tpl["user_id"]),
            "product_id": int(tpl["product_id"]),
            "event_type": tpl["event_type"],
            "price": float(tpl["price"]),
            "event_time_ms": late_ts_ms + i * 10,
            "sent_ts_ms": int(time.time() * 1000),
            "user_session": tpl["user_session"],
        }
        producer.send("clickstream-events", key=str(msg["user_id"]), value=msg)

    # 3. Ещё пачка свежих событий, чтобы гарантировать продвижение watermark на обеих партициях
    for i in range(20):
        tpl = events[i % len(events)]
        msg = {
            "event_id": f"{run_tag}-wm-{i:03d}",
            "user_id": int(tpl["user_id"]) + i,
            "product_id": int(tpl["product_id"]),
            "event_type": "view",
            "price": float(tpl["price"]),
            "event_time_ms": base_now_ms + 30_000 + i * 100,
            "sent_ts_ms": int(time.time() * 1000),
            "user_session": tpl["user_session"],
        }
        producer.send("clickstream-events", key=str(msg["user_id"]), value=msg)

    # 4. Отправляем n_malformed битых событий для проверки DLQ
    expected_dlq_markers = set()
    for i in range(n_malformed):
        marker = f"{run_tag}-bad-{i:02d}"
        expected_dlq_markers.add(marker)
        if i % 2 == 0:
            payload = json.dumps({"event_id": marker, "user_id": 12345, "product_id": 100, "price": -50.0, "event_type": "view"})
        else:
            payload = f"{{corrupted_json:{marker}"
        producer.send("clickstream-events", key=str(i), value=payload)
    producer.flush()

    # Собираем записи из late-events и dlq-events
    got_late_ids = set()
    sample_late = []
    got_dlq_markers = set()
    sample_dlq = []

    deadline = time.time() + 20.0
    while (len(got_late_ids) < n_late or len(got_dlq_markers) < n_malformed) and time.time() < deadline:
        for _tp, msgs in late_consumer.poll(timeout_ms=500).items():
            for m in msgs:
                doc = m.value
                eid = doc.get("event_id", "")
                if eid in expected_late_ids and eid not in got_late_ids:
                    got_late_ids.add(eid)
                    if len(sample_late) < 3:
                        sample_late.append(doc)
        for _tp, msgs in dlq_consumer.poll(timeout_ms=500).items():
            for m in msgs:
                doc = m.value
                raw_str = json.dumps(doc, ensure_ascii=False)
                for mk in expected_dlq_markers:
                    if mk in raw_str and mk not in got_dlq_markers:
                        got_dlq_markers.add(mk)
                        if len(sample_dlq) < 3:
                            sample_dlq.append(doc)

    producer.close()
    late_consumer.close()
    dlq_consumer.close()

    late_ratio = len(got_late_ids) / max(n_normal + len(got_late_ids), 1)
    try:
        requests.post(
            f"{MODEL_URL}/metrics/report",
            json={
                "late_events_inc": len(got_late_ids),
                "late_data_ratio": round(late_ratio, 4),
                "dlq_events_inc": len(got_dlq_markers),
            },
            timeout=2.0,
        )
    except Exception:
        pass

    assert len(got_late_ids) == n_late, f"Expected {n_late} late records, got {len(got_late_ids)}"
    assert len(got_dlq_markers) == n_malformed, f"Expected {n_malformed} DLQ records, got {len(got_dlq_markers)}"

    res = {
        "normal_sent": n_normal,
        "late_expected": n_late,
        "late_handled": len(got_late_ids),
        "late_ratio": round(late_ratio, 4),
        "dlq_expected": n_malformed,
        "dlq_routed": len(got_dlq_markers),
        "sample_late": sample_late[:2],
        "sample_dlq": sample_dlq[:2],
    }
    print(json.dumps(res, indent=2, ensure_ascii=False))
    return res


if __name__ == "__main__":
    test_late_data_and_dlq()
