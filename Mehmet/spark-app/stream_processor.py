import os
import time
import urllib.request
import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, avg, last, when, to_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)

spark = SparkSession.builder \
    .appName("TrafficStreamProcessor") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("timestamp", StringType(), True),
    StructField("junction_id", StringType(), True),
    StructField("queue_length", IntegerType(), True),
    StructField("avg_speed", DoubleType(), True),
    StructField("waiting_time", DoubleType(), True),
    StructField("occupancy", DoubleType(), True),
    StructField("active_plan", StringType(), True)
])

KAFKA_TOPIC = os.getenv("KAFKA_RAW_TOPIC", "traffic.raw")
KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
CH_URL = os.getenv("CLICKHOUSE_URL", "http://localhost:8123")
CH_USER = os.getenv("CLICKHOUSE_USER", "admin")
CH_PASS = os.getenv("CLICKHOUSE_PASSWORD", "admin123")
CH_DB = os.getenv("CLICKHOUSE_DB", "traffic_db")

raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_SERVERS) \
    .option("subscribe", KAFKA_TOPIC) \
    .option("startingOffsets", "latest") \
    .load()

parsed_df = raw_df.selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), schema).alias("data")) \
    .select("data.*") \
    .withColumn("event_time", to_timestamp(col("timestamp")))

windowed_df = parsed_df \
    .withWatermark("event_time", "20 seconds") \
    .groupBy(
        window(col("event_time"), "10 seconds"),
        col("junction_id")
    ) \
    .agg(
        avg("queue_length").alias("avg_queue_length"),
        avg("avg_speed").alias("avg_speed"),
        avg("waiting_time").alias("avg_waiting_time"),
        avg("occupancy").alias("avg_occupancy"),
        last("active_plan", ignorenulls=True).alias("active_plan")
    ) \
    .withColumn(
        "congestion_level",
        when(col("avg_queue_length") >= 12, "YUKSEK")
        .when(col("avg_queue_length") >= 6, "ORTA")
        .otherwise("DUSUK")
    )

def write_to_clickhouse(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        return

    now_ms = time.time() * 1000
    payload_lines = []
    for row in rows:
        w_start = row["window"]["start"].strftime("%Y-%m-%d %H:%M:%S")
        w_end = row["window"]["end"].strftime("%Y-%m-%d %H:%M:%S")
        latency_ms = max(0.0, now_ms - (row["window"]["end"].timestamp() * 1000))

        record = {
            "window_start": w_start,
            "window_end": w_end,
            "junction_id": row["junction_id"],
            "avg_queue_length": round(float(row["avg_queue_length"]), 2),
            "avg_speed": round(float(row["avg_speed"]), 2),
            "avg_waiting_time": round(float(row["avg_waiting_time"]), 2),
            "avg_occupancy": round(float(row["avg_occupancy"] or 0.0), 2),
            "congestion_level": row["congestion_level"],
            "active_plan": row["active_plan"] or "DEFAULT_PLAN",
            "latency_ms": round(latency_ms, 2)
        }
        payload_lines.append(json.dumps(record))

    body = "\n".join(payload_lines).encode("utf-8")
    url = f"{CH_URL}/?query=INSERT%20INTO%20{CH_DB}.traffic_metrics%20FORMAT%20JSONEachRow"
    req = urllib.request.Request(url, data=body, method="POST")
    req.add_header("X-ClickHouse-User", CH_USER)
    req.add_header("X-ClickHouse-Key", CH_PASS)

    try:
        with urllib.request.urlopen(req) as resp:
            print(f"[Batch {batch_id}] {len(payload_lines)} satir ClickHouse'a yazildi.")
    except Exception as e:
        print(f"[Batch {batch_id}] ClickHouse yazma hatasi: {e}")

query = windowed_df.writeStream \
    .outputMode("update") \
    .foreachBatch(write_to_clickhouse) \
    .option("checkpointLocation", "./checkpoint_v2") \
    .start()

print("Spark Structured Streaming calisiyor... (Durdurmak icin Ctrl+C)")
query.awaitTermination()