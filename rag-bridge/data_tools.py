"""
Big Data Tools — 让 RAG 系统能查询大数据平台

提供 3 个 Tool:
    query_redis_rankings   — 实时品类/省份排行榜
    query_mysql_orders     — 历史订单和日统计
    query_hive_warehouse   — 数仓分层查询

每个 Tool 返回结构化数据，LLM 负责组织语言输出。

依赖（与 bigdata-project 共享 Docker 集群）:
    Redis   localhost:6379
    MySQL   localhost:3306 (spark/spark123/ecommerce)
    Hive    localhost:10000
"""

import sys
import socket
from datetime import datetime

# ── Redis ──
def _get_redis():
    import redis
    return redis.Redis(host="localhost", port=6379, decode_responses=True)

# ── MySQL ──
def _get_mysql():
    import pymysql
    return pymysql.connect(
        host="localhost", user="spark", password="spark123",
        database="ecommerce", charset="utf8mb4",
    )

# ── Hive ──
def _get_hive():
    from pyhive import hive
    return hive.Connection(host="localhost", port=10000, username="hive", database="ecommerce")

# ============================================================
# Tool 1: 查 Redis 实时排行榜
# ============================================================
def query_redis_rankings(metric: str = "sales") -> str:
    """查询实时排行榜数据。

    参数:
        metric: 排行榜类型
            "sales"   — 品类销售额排名
            "province" — 省份购买力排名
            "all"     — 全部

    返回:
        格式化的排行榜文本
    """
    r = _get_redis()

    results = []
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    if metric in ("sales", "all"):
        sales = r.zrevrange("sales_rank", 0, 9, withscores=True)
        if sales:
            lines = [f"[品类销售额 Top10 — {now}]"]
            for i, (name, score) in enumerate(sales, 1):
                lines.append(f"  {i}. {name}: ¥{float(score):,.2f}")
            results.append("\n".join(lines))

    if metric in ("province", "all"):
        provinces = r.zrevrange("province_rank", 0, 9, withscores=True)
        if provinces:
            lines = [f"[省份购买力 Top10 — {now}]"]
            for i, (name, score) in enumerate(provinces, 1):
                lines.append(f"  {i}. {name}: ¥{float(score):,.2f}")
            results.append("\n".join(lines))

    if not results:
        return "排行榜暂无数据。请先运行 Spark 分析任务。"

    return "\n\n".join(results)


# ============================================================
# Tool 2: 查 MySQL 业务数据
# ============================================================
def query_mysql_orders(query_type: str = "summary", category: str = None) -> str:
    """查询 MySQL 中的订单和统计信息。

    参数:
        query_type: 查询类型
            "summary"      — 总览（总订单、总销售额、日均）
            "categories"   — 各品类销售分布
            "daily"        — 日统计报表
            "province"     — 各省份订单分布
        category: 按品类筛选（可选，如 "服装"、"电子产品"）

    返回:
        格式化的查询结果
    """
    conn = _get_mysql()
    cur = conn.cursor()

    try:
        if query_type == "summary":
            cur.execute("SELECT COUNT(*), COALESCE(SUM(price),0) FROM orders")
            cnt, total = cur.fetchone()
            cur.execute("SELECT COUNT(DISTINCT category) FROM orders")
            cats = cur.fetchone()[0]
            cur.execute("SELECT stat_date, pv, uv, total_sales, orders FROM daily_stats ORDER BY stat_date DESC LIMIT 1")
            daily = cur.fetchone()
            return (
                f"[订单总览]\n"
                f"  总订单数: {cnt:,}\n"
                f"  总销售额: ¥{float(total or 0):,.2f}\n"
                f"  涉及品类: {cats} 个\n"
                f"  最近日报: {daily[0] if daily else '暂无'} | "
                f"PV={daily[1] if daily else 0:,} | "
                f"UV={daily[2] if daily else 0:,} | "
                f"销售额=¥{float(daily[3] if daily else 0):,.2f}"
            )

        elif query_type == "categories":
            filter_clause = ""
            params = ()
            if category:
                filter_clause = "WHERE category = %s"
                params = (category,)
            cur.execute(
                f"SELECT category, COUNT(*) c, SUM(price) s FROM orders {filter_clause} "
                f"GROUP BY category ORDER BY s DESC"
            , params)
            rows = cur.fetchall()
            lines = [f"[品类销售分布{' - ' + category if category else ''}]"]
            for cat, cnt, total in rows:
                lines.append(f"  {cat}: {cnt} 单, ¥{float(total):,.2f}")
            return "\n".join(lines) if len(lines) > 1 else "该品类暂无数据"

        elif query_type == "daily":
            cur.execute("SELECT stat_date, pv, uv, total_sales, orders FROM daily_stats ORDER BY stat_date DESC LIMIT 7")
            rows = cur.fetchall()
            lines = ["[最近 7 天日报]"]
            for date, pv, uv, sales, orders in rows:
                lines.append(f"  {date}: PV={pv or 0:,}, UV={uv or 0:,}, 销售额=¥{float(sales or 0):,.2f}, 订单={orders or 0:,}")
            return "\n".join(lines) if len(lines) > 1 else "暂无日报数据"

        elif query_type == "province":
            cur.execute("SELECT province, COUNT(*) c, SUM(price) s FROM orders GROUP BY province ORDER BY s DESC LIMIT 10")
            rows = cur.fetchall()
            lines = ["[省份订单分布 Top10]"]
            for prov, cnt, total in rows:
                lines.append(f"  {prov}: {cnt} 单, ¥{float(total):,.2f}")
            return "\n".join(lines) if len(lines) > 1 else "暂无省份数据"

        else:
            return f"未知查询类型: {query_type}。支持: summary, categories, daily, province"

    finally:
        cur.close()
        conn.close()


# ============================================================
# Tool 3: 查 Hive 数仓
# ============================================================
def query_hive_warehouse(table: str = "ads_top_categories") -> str:
    """查询 Hive 数仓中的数据。

    参数:
        table: 表名
            "ads_daily_summary"      — 每日 PV/UV 汇总
            "ads_top_categories"     — 品类销售额 Top10
            "ads_province_sales"     — 省份销售额排行
            "ads_user_retention"     — 用户留存分析

    返回:
        格式化查询结果
    """
    try:
        conn = _get_hive()
        cur = conn.cursor()

        valid_tables = {
            "ads_daily_summary": "每日 PV/UV 汇总",
            "ads_top_categories": "品类销售额 Top10",
            "ads_province_sales": "省份销售额排行",
            "ads_user_retention": "用户留存分析",
        }

        if table not in valid_tables:
            return f"未知表: {table}\n支持的表: {', '.join(valid_tables.keys())}"

        cur.execute(f"SELECT * FROM ecommerce.{table} LIMIT 10")
        rows = cur.fetchall()
        cols = [desc[0] for desc in cur.description]

        if not rows:
            return f"表 {table} 暂无数据。请先运行 Spark 批处理作业。"

        lines = [f"[{valid_tables[table]}]"]
        for row in rows:
            line = "  " + " | ".join(f"{c}={v}" for c, v in zip(cols, row))
            lines.append(line)
        return "\n".join(lines)

    except Exception as e:
        # Hive 可能没运行，返回友好提示
        return (
            f"Hive 连接失败: {e}\n"
            f"提示: 确保 HiveServer2 在 Docker 中运行 (docker compose up -d)\n"
            f"你也可以直接查 MySQL 和 Redis 获取数据。"
        )


# ============================================================
# Tool Registry — 给 LangChain Agent 用
# ============================================================
TOOL_DEFINITIONS = [
    {
        "name": "query_redis_rankings",
        "description": (
            "查询 Redis 中的实时排行榜数据。"
            "当用户问'排名'、'排行榜'、'哪种商品卖得最好'、'哪个省购买力最强'时使用。"
        ),
        "func": query_redis_rankings,
    },
    {
        "name": "query_mysql_orders",
        "description": (
            "查询 MySQL 中的订单和历史统计数据。"
            "当用户问'总共有多少订单'、'销售额多少'、'某品类数据'、'每日统计'、'省份分布'时使用。"
        ),
        "func": query_mysql_orders,
    },
    {
        "name": "query_hive_warehouse",
        "description": (
            "查询 Hive 数仓中的分析报表。"
            "当用户问'PV/UV'、'用户留存'、'数仓数据'时使用。"
        ),
        "func": query_hive_warehouse,
    },
]


# ============================================================
# 快速测试
# ============================================================
if __name__ == "__main__":
    print("=== 测试 Data Tools ===\n")

    print("1. Redis 排行榜:")
    print(query_redis_rankings("all"))
    print()

    print("2. MySQL 总览:")
    print(query_mysql_orders("summary"))
    print()

    print("3. MySQL 品类分布:")
    print(query_mysql_orders("categories"))
    print()

    print("4. Hive 数仓:")
    print(query_hive_warehouse("ads_top_categories"))
