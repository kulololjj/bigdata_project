"""
Spark 批处理分析 — 5 个核心指标

1. PV/UV 统计
2. 转化漏斗（浏览→加购→购买）
3. 热门品类 Top10
4. 用户留存分析
5. 地域购买力排行

输入: HDFS 上的 Parquet 事件数据
输出: Hive 表 / HDFS Parquet

用法:
  spark-submit --master spark://spark-master:7077 \
      scripts/batch_analysis.py --date 2026-06-16
"""

import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def compute_pv_uv(df):
    """指标 1: PV/UV 日统计"""
    print("\n=== 指标 1: PV/UV 统计 ===")
    result = df.agg(
        F.count("*").alias("pv"),
        F.countDistinct("user_id").alias("uv"),
        F.countDistinct("session_id").alias("sessions"),
    ).withColumn("avg_pv_per_user", F.round(F.col("pv") / F.col("uv"), 2))

    result.show()
    return result


def compute_conversion_funnel(df):
    """指标 2: 转化漏斗"""
    print("\n=== 指标 2: 转化漏斗 ===")
    funnel = df.groupBy("event_type").agg(
        F.countDistinct("user_id").alias("users"),
        F.count("*").alias("events"),
    ).orderBy(F.col("events").desc())

    funnel.show()

    # 计算各环节转化率
    page_view = funnel.filter(F.col("event_type") == "page_view").agg(F.max("users")).collect()[0][0] or 1
    add_cart = funnel.filter(F.col("event_type") == "add_cart").agg(F.max("users")).collect()[0][0] or 0
    purchase = funnel.filter(F.col("event_type") == "purchase").agg(F.max("users")).collect()[0][0] or 0

    print(f"浏览 → 加购: {add_cart / page_view * 100:.2f}%")
    print(f"加购 → 购买: {purchase / max(add_cart, 1) * 100:.2f}%")
    print(f"浏览 → 购买（整体转化）: {purchase / page_view * 100:.2f}%")

    return funnel


def compute_top_categories(df):
    """指标 3: 热门品类 Top10（按销售额）"""
    print("\n=== 指标 3: 热门品类 ===")
    result = df.filter(F.col("event_type") == "purchase") \
        .groupBy("category") \
        .agg(
            F.sum("price").alias("total_sales"),
            F.count("*").alias("order_count"),
            F.round(F.avg("price"), 2).alias("avg_price"),
        ) \
        .orderBy(F.col("total_sales").desc()) \
        .limit(10)

    result.show(10, truncate=False)
    return result


def compute_retention(df, analysis_date):
    """指标 4: 用户留存分析"""
    print("\n=== 指标 4: 用户留存 ===")

    # 每日活跃用户
    daily_users = df.groupBy("event_date", "user_id").agg(F.count("*").alias("cnt")) \
        .select("event_date", "user_id")

    # 计算次日留存: 在同一天出现的用户，第二天是否还出现
    day1 = daily_users.withColumnRenamed("event_date", "day1").withColumnRenamed("user_id", "uid1")
    day2 = daily_users.withColumnRenamed("event_date", "day2").withColumnRenamed("user_id", "uid2")

    retention = day1.join(
        day2,
        (F.col("uid1") == F.col("uid2")) &
        (F.date_add(F.col("day1"), 1) == F.col("day2")),
        "left_outer"
    ).groupBy("day1").agg(
        F.countDistinct("uid1").alias("active_users"),
        F.countDistinct("uid2").alias("retained_next_day"),
    ).withColumn(
        "retention_rate",
        F.round(F.col("retained_next_day") / F.col("active_users") * 100, 2)
    ).orderBy("day1")

    retention.show(30, truncate=False)
    return retention


def compute_province_rank(df):
    """指标 5: 地域购买力"""
    print("\n=== 指标 5: 地域购买力 ===")
    result = df.filter(F.col("event_type") == "purchase") \
        .groupBy("province") \
        .agg(
            F.sum("price").alias("total_sales"),
            F.count("*").alias("orders"),
            F.countDistinct("user_id").alias("buyers"),
            F.round(F.avg("price"), 2).alias("avg_order_value"),
        ) \
        .orderBy(F.col("total_sales").desc())

    result.show(31, truncate=False)
    return result


def write_to_hive(spark, df, table_name: str):
    """将 DataFrame 写入 Hive 表"""
    df.write \
        .mode("overwrite") \
        .format("parquet") \
        .saveAsTable(table_name)
    print(f"[Hive] 写入表 {table_name} 完成，行数: {df.count():,}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", help="分析日期 yyyy-MM-dd", default=None)
    parser.add_argument("--input", default="hdfs://namenode:8020/data/events",
                        help="输入路径")
    parser.add_argument("--output", default="hdfs://namenode:8020/data/reports",
                        help="报表输出路径")
    args = parser.parse_args()

    spark = SparkSession.builder \
        .appName("Batch Analysis - Ecommerce KPIs") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.shuffle.partitions", "4") \
        .enableHiveSupport() \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    # ---- 读取数据（自动检测 CSV/Parquet）----
    print(f"[BatchAnalysis] Reading from {args.input}")
    if ".csv" in args.input.lower():
        df = spark.read \
            .option("header", "true") \
            .option("inferSchema", "true") \
            .csv(args.input)
        # CSV 没有 event_date 列，检查并补充
        if "event_date" not in df.columns and "timestamp" in df.columns:
            df = df.withColumn("event_date", F.to_date("timestamp"))
    else:
        df = spark.read.parquet(args.input)

    if args.date:
        df = df.filter(F.col("event_date") == args.date)
        print(f"[BatchAnalysis] Filtered to date: {args.date}")

    total_count = df.count()
    print(f"[BatchAnalysis] Total events: {total_count:,}")

    if total_count == 0:
        print("[BatchAnalysis] No data found. Exiting.")
        sys.exit(0)

    # 缓存提速
    df.cache()

    # ---- 计算指标 ----
    pv_uv = compute_pv_uv(df)
    funnel = compute_conversion_funnel(df)
    top_cat = compute_top_categories(df)
    retention = compute_retention(df, args.date)
    province = compute_province_rank(df)

    # ---- 写入 Hive 表 ----
    print("\n=== 写入 Hive 报表表 ===")
    try:
        write_to_hive(spark, top_cat, "ads_top_categories")
        write_to_hive(spark, province, "ads_province_sales")
        write_to_hive(spark, pv_uv.withColumn("report_date", F.current_date()), "ads_daily_summary")
        write_to_hive(spark, retention, "ads_user_retention")
    except Exception as e:
        print(f"[WARN] Hive write failed (Hive may not be available): {e}")
        print("[INFO] Saving reports to HDFS instead...")
        pv_uv.write.mode("overwrite").parquet(f"{args.output}/pv_uv")
        top_cat.write.mode("overwrite").parquet(f"{args.output}/top_categories")
        province.write.mode("overwrite").parquet(f"{args.output}/province_sales")
        retention.write.mode("overwrite").parquet(f"{args.output}/retention")

    df.unpersist()
    print("\n[BatchAnalysis] Done!")
    spark.stop()


if __name__ == "__main__":
    main()
