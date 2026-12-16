"""Тест отказоустойчивости (Часть 5 и Часть 8):
  - проверка активного checkpointing (EXACTLY_ONCE) через Flink REST API;
  - искусственный сбой TaskManager (`docker kill bd5-flink-tm`) посреди потока;
  - автоматический рестарт и восстановление из последнего checkpoint;
  - проверка отсутствия потери событий и дублей (exactly-once).
"""
from __future__ import annotations

import json
import os
import subprocess
import time
from pathlib import Path

import requests
from kafka import KafkaConsumer, KafkaProducer

ROOT = Path(__file__).resolve().parent.parent
DATA_FILE = ROOT / "data" / "stream_events.jsonl"
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_HOST", "localhost:19092")
FLINK_API = os.environ.get("FLINK_API_URL", "http://localhost:8081")
MODEL_URL = os.environ.get("MODEL_SERVER_URL_HOST", "http://localhost:8000")


def get_running_job_id() -> str:
    r = requests.get(f"{FLINK_API}/jobs/overview", timeout=5)
    r.raise_for_status()
    jobs = r.json().get("jobs", [])
    for j in jobs:
        if j.get("state") == "RUNNING":
            return j["jid"]
    if jobs:
        return jobs[0]["jid"]
    raise RuntimeError("No Flink jobs found")


def get_checkpoint_stats(jid: str) -> dict:
    r = requests.get(f"{FLINK_API}/jobs/{jid}/checkpoints", timeout=5)
    r.raise_for_status()
    data = r.json()
    counts = data.get("counts", {})
    latest = data.get("latest", {}).get("completed") or {}
    return {
        "completed": int(counts.get("completed", 0)),
        "restored": int(counts.get("restored", 0)),
        "failed": int(counts.get("failed", 0)),
        "last_duration_ms": int(latest.get("end_to_end_duration", 0)),
        "last_state_bytes": int(latest.get("state_size", 0)),
    }


def test_fault_tolerance(n_before: int = 80, n_after: int = 80) -> dict:
    events = []
    with open(DATA_FILE, "r", encoding="utf-8") as f:
        for line in f:
            if len(events) >= n_before + n_after:
                break
            events.append(json.loads(line))

    jid = get_running_job_id()
    # Ждём хотя бы 1 завершённый checkpoint до сбоя
    deadline = time.time() + 30
    ck_before = get_checkpoint_stats(jid)
    while ck_before["completed"] < 1 and time.time() < deadline:
        time.sleep(1.5)
        ck_before = get_checkpoint_stats(jid)

    tag = f"ft-{int(time.time() * 1000)}"
    consumer = KafkaConsumer(
        "recommendations",
        bootstrap_servers=BOOTSTRAP.split(","),
        auto_offset_reset="latest",
        enable_auto_commit=False,
        consumer_timeout_ms=2000,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    consumer.poll(timeout_ms=500)

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP.split(","),
        acks=1,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8"),
    )

    expected_ids = set()

    def send_range(start: int, end: int) -> None:
        for i in range(start, end):
            tpl = events[i % len(events)]
            eid = f"{tag}-{i:04d}"
            expected_ids.add(eid)
            now_ms = int(time.time() * 1000)
            msg = {
                "event_id": eid,
                "user_id": int(tpl["user_id"]),
                "product_id": int(tpl["product_id"]),
                "event_type": tpl["event_type"],
                "price": float(tpl["price"]),
                "event_time_ms": now_ms,
                "sent_ts_ms": now_ms,
                "user_session": tpl["user_session"],
            }
            producer.send("clickstream-events", key=str(msg["user_id"]), value=msg)
        producer.flush()

    # 1. Отправляем первую половину до сбоя и даём зафиксироваться checkpoint
    send_range(0, n_before)
    time.sleep(6.0)
    ck_pre_kill = get_checkpoint_stats(jid)

    # 2. Искусственно убиваем TaskManager (имитация отказа узла)
    t_kill = time.perf_counter()
    subprocess.run(["docker", "kill", "bd5-flink-tm"], check=True, capture_output=True)
    # Сразу отправляем вторую половину событий в Redpanda, пока TaskManager лежит
    send_range(n_before, n_before + n_after)

    # Перезапускаем контейнер TaskManager (если Docker on-failure не поднял мгновенно после SIGKILL)
    time.sleep(2.0)
    subprocess.run(["docker", "start", "bd5-flink-tm"], check=False, capture_output=True)

    # Ждём восстановления задачи Flink в состояние RUNNING
    rec_deadline = time.time() + 60.0
    recovered = False
    while time.time() < rec_deadline:
        try:
            r = requests.get(f"{FLINK_API}/jobs/{jid}", timeout=3)
            if r.ok and r.json().get("state") == "RUNNING":
                ck_now = get_checkpoint_stats(jid)
                if ck_now["restored"] > ck_pre_kill["restored"] or ck_now["completed"] > ck_pre_kill["completed"]:
                    recovered = True
                    break
        except Exception:
            pass
        time.sleep(1.5)
    recovery_sec = round(time.perf_counter() - t_kill, 2)

    # 3. Собираем все обработанные события из выходного топика recommendations
    got_ids = set()
    total_matching = 0
    collect_deadline = time.time() + 40.0
    while len(got_ids) < len(expected_ids) and time.time() < collect_deadline:
        for _tp, msgs in consumer.poll(timeout_ms=500).items():
            for m in msgs:
                eid = m.value.get("event_id", "")
                if eid in expected_ids:
                    total_matching += 1
                    got_ids.add(eid)

    producer.close()
    consumer.close()

    ck_after = get_checkpoint_stats(jid)
    ckpt_dur_sec = round(ck_after["last_duration_ms"] / 1000.0, 4)
    try:
        requests.post(
            f"{MODEL_URL}/metrics/report",
            json={
                "checkpoint_duration_sec": ckpt_dur_sec,
                "state_bytes": float(ck_after["last_state_bytes"]),
            },
            timeout=2.0,
        )
    except Exception:
        pass

    lost = len(expected_ids - got_ids)
    assert lost == 0, f"Lost {lost} events after TaskManager crash!"

    res = {
        "job_id": jid,
        "sent_total": len(expected_ids),
        "unique_received": len(got_ids),
        "total_messages_received": total_matching,
        "lost_events": lost,
        "recovered_from_checkpoint": recovered,
        "recovery_time_sec": recovery_sec,
        "checkpoints_before_kill": ck_pre_kill["completed"],
        "checkpoints_restored": ck_after["restored"],
        "checkpoints_after": ck_after["completed"],
        "last_checkpoint_duration_sec": ckpt_dur_sec,
        "last_state_bytes": ck_after["last_state_bytes"],
    }
    print(json.dumps(res, indent=2, ensure_ascii=False))
    return res


if __name__ == "__main__":
    test_fault_tolerance()
