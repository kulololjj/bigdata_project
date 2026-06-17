#!/usr/bin/env python3
"""
历史数据报告生成器 — 定期产出结构化分析报告，供 RAG 索引

用法:
    python3 report_generator.py                     # 生成今天报告
    python3 report_generator.py --date 2026-06-15   # 指定日期
    python3 report_generator.py --mock 7            # 模拟过去 7 天（带变化趋势）
"""

import argparse
import os
import sys
import random
from datetime import date, timedelta

# 确保能 import data_tools
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from data_tools import query_redis_rankings, query_mysql_orders

REPORT_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "reports_history")
os.makedirs(REPORT_DIR, exist_ok=True)


def generate_report(report_date: str, mock_data: dict = None) -> str:
    """生成一份分析报告"""
    if mock_data:
        # 模拟数据（变体，制造趋势感）
        pv = mock_data.get("pv", random.randint(8000, 12000))
        uv = mock_data.get("uv", random.randint(6000, 9500))
        sales = mock_data.get("sales", random.uniform(700000, 1200000))
        top_cat = mock_data.get("top_cat", "电子产品")
        top_prov = mock_data.get("top_prov", "广东")
        orders = mock_data.get("orders", random.randint(400, 600))
        cat_sales = mock_data.get("cat_sales", {})
    else:
        # 真实数据
        try:
            redis_data = query_redis_rankings("all")
            mysql_data = query_mysql_orders("summary")
        except:
            redis_data = "Redis 数据暂不可用"
            mysql_data = "MySQL 数据暂不可用"

    # ── 构建报告 ──
    report = f"""## 电商日报 — {report_date}

### 核心指标
- PV（页面浏览量）: {pv if mock_data else '见MySQL日报' :,}
- UV（独立访客）: {uv if mock_data else '见MySQL日报' :,}
- 总销售额: ¥{sales if mock_data else '见MySQL日报' :,.2f}
- 订单数: {orders if mock_data else '见MySQL日报' :,}

### 品类分析
"""

    if mock_data and cat_sales:
        for i, (cat, s) in enumerate(sorted(cat_sales.items(), key=lambda x: x[1], reverse=True), 1):
            share = s / sum(cat_sales.values()) * 100
            report += f"- {i}. {cat}: ¥{s:,.0f} (占比 {share:.1f}%)\n"
    else:
        report += f"- 详见 Redis 实时排行榜: {redis_data[:500] if not mock_data else ''}\n"

    report += f"\n### 地域分析\n"
    if mock_data:
        report += f"- 购买力最强省份: {top_prov}\n"
        report += f"- 销售额 TOP3 省份贡献了约 25% 的 GMV\n"
    else:
        report += f"- 详见 MySQL 省份分布查询\n"

    report += f"\n### 趋势观察\n"
    report += f"- 日期: {report_date}\n"
    report += f"- 本报告作为历史数据存档，可用于环比、同比分析\n"
    if mock_data:
        report += f"- 品类集中度: {top_cat} 以 {cat_sales.get(top_cat, 0)/sum(cat_sales.values())*100:.0f}% 占比领先\n"

    return report


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", help="报告日期 yyyy-MM-dd")
    parser.add_argument("--mock", type=int, default=0, help="模拟过去 N 天")
    parser.add_argument("--output", help="输出目录")
    args = parser.parse_args()

    if args.mock > 0:
        # 模拟多天历史数据（制造趋势）
        base_sales = 800000
        base_orders = 500
        categories = {"电子产品": 0.45, "家居": 0.25, "服装": 0.12, "食品": 0.10, "图书": 0.08}
        provinces = ["广东", "浙江", "江苏", "北京", "上海", "四川", "湖北", "山东"]

        for i in range(args.mock, 0, -1):
            d = date.today() - timedelta(days=i)
            # 制造波动趋势
            trend = 1.0 + random.uniform(-0.15, 0.20) + (args.mock - i) * 0.02  # 轻微上升趋势
            sales = base_sales * trend
            orders = int(base_orders * trend)
            pv = int(10000 * trend)
            uv = int(8000 * trend)

            cat_sales = {c: sales * r * random.uniform(0.9, 1.1) for c, r in categories.items()}
            top_prov = random.choice(provinces)

            mock = {"pv": pv, "uv": uv, "sales": sales, "orders": orders,
                    "top_cat": "电子产品", "top_prov": top_prov, "cat_sales": cat_sales}
            report = generate_report(str(d), mock)

            fname = os.path.join(REPORT_DIR, f"daily_report_{d}.txt")
            with open(fname, "w") as f:
                f.write(report)
            print(f"✅ {fname}  (销售额: ¥{sales:,.0f}, 订单: {orders})")

        print(f"\n生成了 {args.mock} 份历史报告 → {REPORT_DIR}")

    else:
        d = args.date or str(date.today())
        report = generate_report(d)
        fname = os.path.join(REPORT_DIR, f"daily_report_{d}.txt")
        with open(fname, "w") as f:
            f.write(report)
        print(f"✅ {fname}")


if __name__ == "__main__":
    main()
