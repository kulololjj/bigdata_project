#!/usr/bin/env python3
"""
Spark ↔ MySQL ↔ Redis 集成 Demo

演示:
  1. Spark 读 MySQL 业务表
  2. Spark 写分析结果回 MySQL
  3. Spark 写排行榜到 Redis（实时大屏用）
"""

import os
import json

os.environ["JAVA_HOME"] = "/home/kulolo/local/jdk-11.0.31+11"
os.environ["PYSPARK_PYTHON"] = "/home/kulolo/miniconda3/bin/python3"
os.environ["PYSPARK_DRIVER_PYTHON"] = "/home/kulolo/miniconda3/bin/python3"

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ── Spark Session ──
spark = SparkSession.builder \
    .appName("MySQL_Redis_Demo") \
    .master("local[2]") \
    .config("spark.driver.memory", "512m") \
    .config("spark.jars.packages", "mysql:mysql-connector-java:8.0.33") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ============================================================
# 1. 生成数据 → 写 MySQL（模拟业务库写入）
# ============================================================
print("=" * 50)
print("1. Spark → MySQL: 写入模拟订单数据")
print("=" * 50)

# 生成一些订单数据
import sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from data_generator import EventGenerator

gen = EventGenerator(total_users=10000, seed=123)
events = gen.generate_batch(5000)

# 筛选购买事件作为"订单"
orders = [e for e in events if e["event_type"] == "purchase"]
print(f"Generated {len(orders)} purchase orders")

# 用 PySpark 写 MySQL
if orders:
    df_orders = spark.createDataFrame(orders) \
        .select("event_id", "user_id", "product_id", "category",
                "price", "province", "device", "timestamp") \
        .withColumnRenamed("event_id", "order_id") \
        .withColumn("created_at", F.to_timestamp("timestamp")) \
        .drop("timestamp")

    df_orders.write \
        .format("jdbc") \
        .option("url", "jdbc:mysql://localhost:3306/ecommerce") \
        .option("dbtable", "orders") \
        .option("driver", "com.mysql.cj.jdbc.Driver") \
        .option("user", "spark") \
        .option("password", "spark123") \
        .mode("overwrite") \
        .save()

    print(f"✅ 写入 {df_orders.count()} 条订单到 MySQL ecommerce.orders")

# ============================================================
# 2. Spark 读 MySQL → 分析
# ============================================================
print("\n" + "=" * 50)
print("2. MySQL → Spark: 读取业务表做分析")
print("=" * 50)

df_mysql = spark.read \
    .format("jdbc") \
    .option("url", "jdbc:mysql://localhost:3306/ecommerce") \
    .option("dbtable", "orders") \
    .option("driver", "com.mysql.cj.jdbc.Driver") \
    .option("user", "spark") \
    .option("password", "spark123") \
    .load()

print(f"从 MySQL 读取: {df_mysql.count()} 条订单")
print("Schema:", df_mysql.columns)

# 按品类汇总
print("\n品类销售额 (MySQL → Spark → 分析):")
df_mysql.groupBy("category") \
    .agg(
        F.round(F.sum("price"), 2).alias("total_sales"),
        F.count("*").alias("orders")
    ) \
    .orderBy("total_sales", ascending=False) \
    .show(5, truncate=False)

# ============================================================
# 3. Spark 写分析结果回 MySQL
# ============================================================
print("\n" + "=" * 50)
print("3. Spark → MySQL: 写入日统计报表")
print("=" * 50)

daily = df_mysql.agg(
    F.count("*").alias("pv"),
    F.countDistinct("user_id").alias("uv"),
    F.round(F.sum("price"), 2).alias("total_sales"),
    F.count("*").alias("orders"),
).withColumn("stat_date", F.current_date())

daily.write \
    .format("jdbc") \
    .option("url", "jdbc:mysql://localhost:3306/ecommerce") \
    .option("dbtable", "daily_stats") \
    .option("driver", "com.mysql.cj.jdbc.Driver") \
    .option("user", "spark") \
    .option("password", "spark123") \
    .mode("overwrite") \
    .save()

daily.show()
print("✅ 日统计已写入 MySQL daily_stats 表")

# ============================================================
# 4. 品类排行榜 → Redis（给实时大屏用）
# ============================================================
print("\n" + "=" * 50)
print("4. Spark → Redis: 品类排行榜")
print("=" * 50)

try:
    import redis
    r = redis.Redis(host="localhost", port=6379, decode_responses=True)

    top_categories = df_mysql.groupBy("category") \
        .agg(F.round(F.sum("price"), 2).alias("sales")) \
        .orderBy("sales", ascending=False) \
        .collect()

    # 写 Redis Sorted Set
    pipeline = r.pipeline()
    for row in top_categories:
        pipeline.zadd("sales_rank", {row["category"]: float(row["sales"])})
    pipeline.execute()

    # 查询排行榜
    rank = r.zrevrange("sales_rank", 0, 9, withscores=True)
    print("Redis 品类销售额排行榜 Top 10:")
    for i, (cat, score) in enumerate(rank, 1):
        print(f"  {i}. {cat:8s}  ¥{score:>12,.2f}")

    # 省份排行榜
    province_sales = df_mysql.groupBy("province") \
        .agg(F.round(F.sum("price"), 2).alias("sales")) \
        .orderBy("sales", ascending=False) \
        .limit(20) \
        .collect()

    pipe2 = r.pipeline()
    for row in province_sales:
        pipe2.zadd("province_rank", {row["province"]: float(row["sales"])})
    pipe2.execute()

    print(f"\nRedis 省份排行榜 Top 5:")
    p_rank = r.zrevrange("province_rank", 0, 4, withscores=True)
    for i, (prov, score) in enumerate(p_rank, 1):
        print(f"  {i}. {prov:8s}  ¥{score:>12,.2f}")

    print("\n✅ Redis 排行榜已写入！（可被 Dashboard 实时读取）")

except ImportError:
    print("⚠️  redis-py 未安装。安装: pip install redis")
    print("   Redis 服务端已在 Docker 运行，只是 Python 客户端没装")

spark.stop()
print("\n🎉 Spark ↔ MySQL ↔ Redis 集成 Demo 完成！")
