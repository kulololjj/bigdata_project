#!/usr/bin/env python3
"""
Kafka 实时流 → Spark Streaming 全链路 Demo

数据流:
  data_generator → Kafka(topic:events) → Spark Streaming → 清洗 → Parquet → HDFS

用法:
  # 1. 先启动 producer
  python3 scripts/kafka_streaming_demo.py producer --rate 100 &

  # 2. 再启动 consumer (Spark Streaming)
  python3 scripts/kafka_streaming_demo.py consumer

  # 或者一键跑
  python3 scripts/kafka_streaming_demo.py all --count 5000
"""

import argparse
import json
import os
import sys
import time
import uuid
from datetime import datetime, timedelta

os.environ["JAVA_HOME"] = "/home/kulolo/local/jdk-11.0.31+11"
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT_ROOT, "scripts"))

from data_generator import EventGenerator

# ============================================================
# Producer: 实时发送到 Kafka
# ============================================================
def run_producer(bootstrap: str, topic: str, rate: int, count: int = None):
    from kafka import KafkaProducer

    print(f"[Producer] Connecting to {bootstrap} ...")
    try:
        producer = KafkaProducer(
            bootstrap_servers=bootstrap,
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            acks=1,
            max_block_ms=10000,
        )
    except Exception as e:
        print(f"[Producer] ❌ Kafka broker not available at {bootstrap}")
        print("[Producer] Make sure Kafka is running: docker compose ps kafka")
        sys.exit(1)

    gen = EventGenerator(total_users=100000, seed=42)
    print(f"[Producer] ✅ Connected. Sending at {rate} events/sec to topic '{topic}'")
    sent = 0
    batch = []
    interval = 1.0 / max(rate, 1)

    try:
        target = count if count else float("inf")
        while sent < target:
            event = gen.generate_one()
            batch.append(event)
            sent += 1

            if len(batch) >= rate or sent >= target:
                for e in batch:
                    producer.send(topic, value=e)
                producer.flush()
                print(f"[Producer] Sent {sent:,}/{target if count else '∞':} events", end="\r")
                batch = []
                if sent >= target:
                    break
            time.sleep(interval)
    except KeyboardInterrupt:
        pass
    finally:
        for e in batch:
            producer.send(topic, value=e)
        producer.flush()
        producer.close()
        print(f"\n[Producer] Done. Total: {sent:,} events")


# ============================================================
# Consumer: Spark Streaming 消费 Kafka → ETL → 存储
# ============================================================
def run_consumer(bootstrap: str, topic: str, output: str, duration: int):
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import (
        DoubleType, IntegerType, StringType,
        StructField, StructType, TimestampType,
    )

    print(f"[Consumer] Starting Spark Streaming...")
    print(f"[Consumer] Source: {bootstrap}/{topic}")
    print(f"[Consumer] Output: {output}")

    spark = SparkSession.builder \
        .appName("KafkaStreamingDemo") \
        .master("local[2]") \
        .config("spark.driver.memory", "1g") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.streaming.schemaInference", "true") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    # Schema
    schema = StructType([
        StructField("event_id", StringType()),
        StructField("user_id", IntegerType()),
        StructField("event_type", StringType()),
        StructField("product_id", IntegerType()),
        StructField("category", StringType()),
        StructField("price", DoubleType()),
        StructField("timestamp", StringType()),
        StructField("session_id", StringType()),
        StructField("device", StringType()),
        StructField("province", StringType()),
    ])

    # Read Kafka stream
    raw = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", bootstrap) \
        .option("subscribe", topic) \
        .option("startingOffsets", "latest") \
        .option("maxOffsetsPerTrigger", 5000) \
        .load()

    # Parse JSON
    parsed = raw \
        .select(F.from_json(F.col("value").cast("string"), schema).alias("data")) \
        .select("data.*") \
        .withColumn("event_ts", F.to_timestamp("timestamp")) \
        .withColumn("event_date", F.to_date("event_ts")) \
        .withColumn("event_hour", F.hour("event_ts"))

    # Real-time metrics (用 event_ts 做 watermark，它是 TIMESTAMP)
    metrics = parsed \
        .withWatermark("event_ts", "1 minute") \
        .groupBy("event_type") \
        .count()

    # Write to console (实时看结果)
    console_query = metrics.writeStream \
        .format("console") \
        .outputMode("complete") \
        .trigger(processingTime="5 seconds") \
        .option("truncate", "false") \
        .start()

    # Write to Parquet (by date)
    parquet_query = parsed.writeStream \
        .format("parquet") \
        .option("path", f"{output}/streaming_events") \
        .option("checkpointLocation", f"{output}/_checkpoint") \
        .partitionBy("event_date") \
        .trigger(processingTime="10 seconds") \
        .outputMode("append") \
        .start()

    print(f"[Consumer] ✅ Streaming started. Running for {duration}s...")
    print(f"[Consumer] Real-time metrics:")

    # Run for the specified duration
    console_query.awaitTermination(duration)

    # Stop
    console_query.stop()
    parquet_query.stop()

    # Show final stats
    print(f"\n[Consumer] === Final Stats ===")
    final = spark.read.parquet(f"{output}/streaming_events")
    total = final.count()
    print(f"Total events processed: {total:,}")

    if total > 0:
        final.groupBy("event_type").count().orderBy("count", ascending=False).show()
        final.groupBy("category").agg(
            F.round(F.sum("price"), 2).alias("sales")
        ).orderBy("sales", ascending=False).show(5, truncate=False)

    spark.stop()
    print("[Consumer] Done.")


# ============================================================
# CLI
# ============================================================
def main():
    parser = argparse.ArgumentParser(description="Kafka Streaming Pipeline Demo")
    sub = parser.add_subparsers(dest="cmd")

    # producer
    pp = sub.add_parser("producer")
    pp.add_argument("--bootstrap", default="localhost:9092")
    pp.add_argument("--topic", default="events")
    pp.add_argument("--rate", type=int, default=100)
    pp.add_argument("--count", type=int, default=None)

    # consumer
    cp = sub.add_parser("consumer")
    cp.add_argument("--bootstrap", default="localhost:9092")
    cp.add_argument("--topic", default="events")
    cp.add_argument("--output", default=f"{PROJECT_ROOT}/data")
    cp.add_argument("--duration", type=int, default=60, help="Run duration in seconds")

    # all (一键全流程)
    ap = sub.add_parser("all")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="events")
    ap.add_argument("--rate", type=int, default=500)
    ap.add_argument("--count", type=int, default=5000)
    ap.add_argument("--duration", type=int, default=30)
    ap.add_argument("--output", default=f"{PROJECT_ROOT}/data")

    args = parser.parse_args()

    if args.cmd == "producer":
        run_producer(args.bootstrap, args.topic, args.rate, args.count)
    elif args.cmd == "consumer":
        run_consumer(args.bootstrap, args.topic, args.output, args.duration)
    elif args.cmd == "all":
        print("=" * 60)
        print("  🎯 Kafka → Spark Streaming 全链路")
        print("=" * 60)
        print(f"  Events: {args.count:,}")
        print(f"  Rate:   {args.rate}/sec")
        print(f"  Topic:  {args.topic}")
        print(f"  Output: {args.output}/streaming_events/")
        print("=" * 60)

        # 通过 Docker Kafka 确保 topic 存在
        print("\n[Setup] Ensuring Kafka topic exists...")
        import subprocess
        subprocess.run([
            "docker", "exec", "kafka-broker",
            "/opt/kafka/bin/kafka-topics.sh", "--create",
            "--bootstrap-server", "localhost:9092",
            "--topic", args.topic,
            "--partitions", "2", "--replication-factor", "1"
        ], capture_output=True)

        # Start producer in a thread
        import threading
        producer_thread = threading.Thread(
            target=run_producer,
            args=(args.bootstrap, args.topic, args.rate, args.count),
            daemon=True
        )
        producer_thread.start()

        time.sleep(2)  # Let producer start sending

        # Start consumer (Spark Streaming)
        run_consumer(args.bootstrap, args.topic, args.output, args.duration)

        producer_thread.join(timeout=5)
        print("\n🎉 Full pipeline complete!")


if __name__ == "__main__":
    main()
