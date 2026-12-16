"""Часть 4: Spark Structured Streaming (local mode) + Kafka/Redpanda + ONNX Runtime.

Реализует:
  - чтение событий из топика Redpanda/Kafka;
  - инференс ONNX-модели внутри foreachBatch с broadcast-байтами модели;
  - идемпотентную запись с дедупликацией по event_id и checkpointLocation;
  - замер end-to-end задержки micro-batch (p50/p95/p99) для сравнения с Flink;
  - проверку идемпотентности при перезапуске с тем же checkpointLocation.
"""
from __future__ import annotations

import json
import os
import shutil
import sys
import time
from pathlib import Path

import numpy as np
import onnxruntime as ort
import pandas as pd
from kafka import KafkaProducer

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from shared.features import build_feature_vector  # noqa: E402

DATA_DIR = ROOT / "data"
MODELS_DIR = ROOT / "model_server" / "models"
WORK_DIR = ROOT / "work"


def find_java_home() -> str | None:
    for base in [Path.home() / ".jdk", Path("/usr/lib/jvm")]:
        if base.exists():
            for cand in sorted(base.iterdir(), reverse=True):
                if (cand / "bin" / "java").exists():
                    return str(cand)
    return os.environ.get("JAVA_HOME")


def run_spark_part4(brokers: str = "localhost:19092", n_events: int = 200) -> dict:
    java_home = find_java_home()
    if java_home:
        os.environ["JAVA_HOME"] = java_home
        os.environ["PATH"] = f"{java_home}/bin:" + os.environ.get("PATH", "")

    try:
        import pyspark  # noqa: F401
    except ImportError:
        user_site = str(Path.home() / ".local" / "lib" / f"python{sys.version_info.major}.{sys.version_info.minor}" / "site-packages")
        if user_site not in sys.path:
            sys.path.append(user_site)

    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

    spark_dir = WORK_DIR / "spark_part4"
    if spark_dir.exists():
        shutil.rmtree(spark_dir)
    ckpt_dir = spark_dir / "checkpoints"
    out_dir = spark_dir / "predictions.parquet"
    spark_dir.mkdir(parents=True, exist_ok=True)

    topic = f"spark-part4-{int(time.time())}"
    seed = json.loads((DATA_DIR / "seed_features.json").read_text(encoding="utf-8"))
    meta = json.loads((MODELS_DIR / "model_meta.json").read_text(encoding="utf-8"))
    model_bytes_raw = (MODELS_DIR / "reco_ranker.onnx").read_bytes()

    # Отправляем n_events реальных событий с меткой sent_ts_ms в отдельный топик Redpanda
    events = []
    with open(DATA_DIR / "stream_events.jsonl", "r", encoding="utf-8") as f:
        for line in f:
            if len(events) >= n_events:
                break
            events.append(json.loads(line))

    spark_ver = __import__("pyspark").__version__
    scala_bin = "2.13" if spark_ver.startswith("4.") else "2.12"
    kafka_pkg = f"org.apache.spark:spark-sql-kafka-0-10_{scala_bin}:{spark_ver}"

    spark = (
        SparkSession.builder.appName("BigData_Lab5_Part4_SparkONNX")
        .master("local[2]")
        .config("spark.driver.memory", "512m")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.jars.packages", kafka_pkg)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    bc_model = spark.sparkContext.broadcast(model_bytes_raw)
    seen_ids: set[str] = set()
    all_records: list[dict] = []

    schema = StructType(
        [
            StructField("event_id", StringType()),
            StructField("user_id", LongType()),
            StructField("product_id", LongType()),
            StructField("price", DoubleType()),
            StructField("orig_event_time", StringType()),
            StructField("sent_ts_ms", LongType()),
        ]
    )

    def score_batch(batch_df, batch_id: int) -> None:
        pdf = batch_df.toPandas()
        if pdf.empty:
            return
        # Идемпотентность: дедупликация по event_id перед записью
        pdf = pdf.drop_duplicates(subset=["event_id"])
        pdf = pdf[~pdf["event_id"].isin(seen_ids)]
        if pdf.empty:
            return

        sess = ort.InferenceSession(bc_model.value, providers=["CPUExecutionProvider"])
        inp_name = sess.get_inputs()[0].name
        mat = np.empty((len(pdf), 10), dtype=np.float32)
        for idx, row in enumerate(pdf.itertuples(index=False)):
            vec, _, _ = build_feature_vector(
                event={"price": row.price, "orig_event_time": row.orig_event_time},
                user_feat=seed["users"].get(str(row.user_id)),
                prod_feat=seed["products"].get(str(row.product_id)),
                session_velocity=1.0,
                global_cart_rate=float(meta["global_cart_rate"]),
                prior_views=float(meta["prior_views"]),
            )
            mat[idx] = vec
        scores = sess.run(None, {inp_name: mat})[1][:, 1]
        pred_ts_ms = int(time.time() * 1000)

        pdf["score"] = scores.astype(float)
        pdf["model_version"] = meta["model_version"]
        pdf["pred_ts_ms"] = pred_ts_ms
        pdf["e2e_latency_ms"] = np.maximum(0.0, pred_ts_ms - pdf["sent_ts_ms"].astype(float))

        for rec in pdf.to_dict(orient="records"):
            seen_ids.add(rec["event_id"])
            all_records.append(rec)

        pd.DataFrame(all_records).to_parquet(out_dir, index=False)

    def start_stream(trigger_ms: str = "200 milliseconds"):
        raw = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", brokers)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .load()
        )
        parsed = (
            raw.selectExpr("CAST(value AS STRING) AS json_str")
            .select(F.from_json(F.col("json_str"), schema).alias("d"))
            .select("d.*")
        )
        return (
            parsed.writeStream.foreachBatch(score_batch)
            .option("checkpointLocation", str(ckpt_dir))
            .trigger(processingTime=trigger_ms)
            .outputMode("append")
            .start()
        )

    from kafka.admin import KafkaAdminClient, NewTopic

    admin = KafkaAdminClient(bootstrap_servers=brokers.split(","))
    try:
        admin.create_topics([NewTopic(name=topic, num_partitions=2, replication_factor=1)])
    except Exception:
        pass
    finally:
        admin.close()
    time.sleep(1.0)

    producer = KafkaProducer(
        bootstrap_servers=brokers.split(","),
        acks=1,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    # Запуск 1: поток предиктов с живым замером end-to-end задержки micro-batch
    q1 = start_stream("200 milliseconds")
    # Прогрев первого пустого/начального микробатча Spark, чтобы не включать холодный старт в p50/p95
    time.sleep(4.0)
    for i, ev in enumerate(events):
        msg = {
            "event_id": f"sp-{i:04d}",
            "user_id": int(ev["user_id"]),
            "product_id": int(ev["product_id"]),
            "price": float(ev["price"]),
            "orig_event_time": ev["orig_event_time"],
            "sent_ts_ms": int(time.time() * 1000),
        }
        producer.send(topic, value=msg)
        if i % 10 == 0:
            producer.flush()
            time.sleep(0.05)
    producer.flush()

    deadline = time.time() + 25
    while len(all_records) < n_events and time.time() < deadline:
        time.sleep(0.3)
    q1.stop()
    count_after_run1 = len(all_records)

    # Запуск 2 (проверка идемпотентности и exactly-once): перезапуск с тем же checkpointLocation
    # плюс повторная отправка тех же 20 event_id
    for i in range(20):
        ev = events[i]
        producer.send(
            topic,
            value={
                "event_id": f"sp-{i:04d}",
                "user_id": int(ev["user_id"]),
                "product_id": int(ev["product_id"]),
                "price": float(ev["price"]),
                "orig_event_time": ev["orig_event_time"],
                "sent_ts_ms": int(time.time() * 1000),
            },
        )
    producer.flush()

    q2 = start_stream("200 milliseconds")
    time.sleep(4.0)
    q2.stop()
    producer.close()
    spark.stop()

    res_df = pd.read_parquet(out_dir)
    lat = res_df["e2e_latency_ms"].to_numpy(dtype=np.float64)
    unique_ids = int(res_df["event_id"].nunique())
    total_rows = int(len(res_df))

    result = {
        "spark_version": spark_ver,
        "topic": topic,
        "sent_events": n_events,
        "scored_run1": count_after_run1,
        "rows_after_restart_and_dup_replay": total_rows,
        "unique_event_ids": unique_ids,
        "idempotency_passed": (unique_ids == total_rows == count_after_run1),
        "spark_e2e_p50_ms": round(float(np.percentile(lat, 50)), 2),
        "spark_e2e_p95_ms": round(float(np.percentile(lat, 95)), 2),
        "spark_e2e_p99_ms": round(float(np.percentile(lat, 99)), 2),
        "model_version": meta["model_version"],
        "mlflow_run_id": meta["mlflow_run_id"],
    }
    (WORK_DIR / "spark_part4_result.json").write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return result


if __name__ == "__main__":
    run_spark_part4()
