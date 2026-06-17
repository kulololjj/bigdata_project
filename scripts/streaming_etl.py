"""
Spark Structured Streaming — 实时消费 Kafka 并写入 HDFS

Kafka(topic:events) → 数据清洗 → 按日期分区写 Parquet 到 HDFS
                                   /data/events/yyyy-MM-dd/

HDFS 副本数设为 1（学习环境）

用法:
  spark-submit --master spark://spark-master:7077 \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
      scripts/streaming_etl.py
"""

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ---- Schema 定义 ----
EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("user_id", IntegerType(), True),
    StructField("event_type", StringType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("category", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("timestamp", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("device", StringType(), True),
    StructField("province", StringType(), True),
])

# 有效的事件类型
VALID_EVENT_TYPES = {"page_view", "add_cart", "purchase", "search"}
VALID_DEVICES = {"mobile", "web", "app"}


def main():
    spark = SparkSession.builder \
        .appName("Streaming ETL - Kafka to HDFS") \
        .config("spark.sql.streaming.schemaInference", "true") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.shuffle.partitions", "4") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    # ---- 从 Kafka 读取 ----
    kafka_brokers = sys.argv[1] if len(sys.argv) > 1 else "kafka:9092"
    topic = sys.argv[2] if len(sys.argv) > 2 else "events"

    print(f"[StreamingETL] Connecting to Kafka at {kafka_brokers}, topic={topic}")

    raw_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_brokers) \
        .option("subscribe", topic) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .option("maxOffsetsPerTrigger", 10000) \
        .load()

    # ---- 解析 JSON ----
    parsed = raw_stream \
        .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("data")) \
        .select("data.*")

    # ---- 数据清洗 ----
    cleaned = parsed \
        .withColumn("price", F.col("price").cast(DoubleType())) \
        .withColumn("user_id", F.col("user_id").cast(IntegerType())) \
        .withColumn("product_id", F.col("product_id").cast(IntegerType())) \
        .withColumn("event_ts", F.to_timestamp("timestamp")) \
        .filter(F.col("event_id").isNotNull()) \
        .filter(F.col("user_id").isNotNull()) \
        .filter(F.col("event_type").isin(VALID_EVENT_TYPES)) \
        .filter(F.col("device").isin(VALID_DEVICES)) \
        .filter(F.col("price") > 0) \
        .filter(F.col("event_ts").isNotNull()) \
        .withColumn("event_date", F.to_date("event_ts")) \
        .withColumn("event_hour", F.hour("event_ts")) \
        .drop("timestamp")

    # ---- 写入 HDFS（按日期分区）----
    output_path = sys.argv[3] if len(sys.argv) > 3 else "hdfs://namenode:8020/data/events"

    query = cleaned \
        .repartition(2) \
        .writeStream \
        .format("parquet") \
        .option("path", output_path) \
        .option("checkpointLocation", "hdfs://namenode:8020/checkpoints/streaming-etl") \
        .partitionBy("event_date") \
        .trigger(processingTime="30 seconds") \
        .outputMode("append") \
        .start()

    print(f"[StreamingETL] Started. Writing to {output_path}")
    query.awaitTermination()


if __name__ == "__main__":
    main()
