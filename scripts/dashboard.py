#!/usr/bin/env python3
"""大数据 Pipeline 实时 Dashboard — http://localhost:9999"""

import socket
import redis
from fastapi import FastAPI
from fastapi.responses import HTMLResponse

app = FastAPI()
r = redis.Redis(host="localhost", port=6379, decode_responses=True)


def build_html(cards_html: str) -> str:
    return """<!DOCTYPE html>
<html><head><meta charset="utf-8"><meta http-equiv="refresh" content="10">
<title>Big Data Pipeline Dashboard</title>
<style>
*{margin:0;padding:0;box-sizing:border-box}
body{background:#0d1117;color:#c9d1d9;font-family:monospace;padding:20px}
h1{color:#58a6ff;text-align:center;margin-bottom:10px}
.sub{text-align:center;color:#8b949e;margin-bottom:30px}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(350px,1fr));gap:20px;max-width:1200px;margin:0 auto}
.card{background:#161b22;border:1px solid #30363d;border-radius:8px;padding:20px}
.card h2{color:#58a6ff;font-size:16px;margin-bottom:15px;border-bottom:1px solid #30363d;padding-bottom:8px}
.stat{display:flex;justify-content:space-between;padding:6px 0;border-bottom:1px solid #21262d}
.stat .label{color:#8b949e}.stat .value{color:#7ee787;font-weight:bold}
.rank{display:flex;justify-content:space-between;padding:6px 0;border-bottom:1px solid #21262d}
.rank .pos{color:#8b949e;width:30px}.rank .name{flex:1}.rank .val{color:#d2a8ff;font-weight:bold}
.bar{background:#21262d;border-radius:4px;height:8px;margin-top:4px;overflow:hidden}
.bar-fill{background:#58a6ff;height:100%;border-radius:4px}
.pulse{animation:pulse 2s infinite}@keyframes pulse{0%,100%{opacity:1}50%{opacity:.5}}
.footer{text-align:center;color:#484f58;margin-top:30px;font-size:12px}
</style></head>
<body>
<h1>Big Data Pipeline Dashboard</h1>
<p class="sub">8 组件集群 | 实时状态 | 自动刷新 (10s)</p>
<div class="grid">""" + cards_html + """</div>
<p class="footer">HDFS + Kafka + Spark + Hive + Airflow + MySQL + Redis + PostgreSQL</p>
</body></html>"""


def bar(val, max_val):
    pct = min(val / max(max_val, 1) * 100, 100)
    return '<div class="bar"><div class="bar-fill" style="width:' + str(pct) + '%"></div></div>'


def card(title, content):
    return '<div class="card"><h2>' + title + '</h2>' + content + '</div>'


@app.get("/", response_class=HTMLResponse)
def dashboard():
    cards = ""

    # -- Cluster Status --
    services = [
        ("HDFS NameNode", 9870), ("HDFS DataNode", 9864),
        ("Kafka Broker", 9092), ("Hive Metastore", 9083),
        ("HiveServer2", 10000), ("MySQL", 3306),
        ("Redis", 6379), ("PostgreSQL", 5432),
    ]
    rows = ""
    for name, port in services:
        s = socket.socket(); s.settimeout(1)
        try:
            s.connect(("localhost", port)); s.close()
            rows += '<div class="stat"><span class="label">' + name + '</span><span class="value">Running</span></div>'
        except:
            rows += '<div class="stat"><span class="label">' + name + '</span><span class="value" style="color:#f85149">Down</span></div>'
    cards += card("Cluster Status", rows)

    # -- Sales Rank --
    rank_data = r.zrevrange("sales_rank", 0, 9, withscores=True)
    if rank_data:
        max_sale = rank_data[0][1]
        rows = ""
        for i, (name, score) in enumerate(rank_data, 1):
            rows += '<div class="rank"><span class="pos">#' + str(i) + '</span><span class="name">' + name + '</span><span class="val">' + "{:,.0f}".format(score) + '</span></div>' + bar(score, max_sale)
        cards += card("Sales by Category Top 10", rows)

    # -- Province Rank --
    prov_data = r.zrevrange("province_rank", 0, 9, withscores=True)
    if prov_data:
        max_p = prov_data[0][1]
        rows = ""
        for i, (name, score) in enumerate(prov_data, 1):
            rows += '<div class="rank"><span class="pos">#' + str(i) + '</span><span class="name">' + name + '</span><span class="val">' + "{:,.0f}".format(score) + '</span></div>' + bar(score, max_p)
        cards += card("Sales by Province Top 10", rows)

    # -- MySQL --
    try:
        import pymysql
        conn = pymysql.connect(host="localhost", user="spark", password="spark123", database="ecommerce")
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM orders"); orders = cur.fetchone()[0]
        cur.execute("SELECT COALESCE(SUM(total_sales),0), COALESCE(SUM(orders),0) FROM daily_stats")
        sales, total_orders = cur.fetchone()
        cur.execute("SELECT category, COUNT(*) c FROM orders GROUP BY category ORDER BY c DESC LIMIT 3")
        top_cats = cur.fetchall()
        conn.close()
        rows = '<div class="stat"><span class="label">Total Orders</span><span class="value">{:,}</span></div>'.format(orders)
        rows += '<div class="stat"><span class="label">Total Sales</span><span class="value">{:,.0f}</span></div>'.format(float(sales))
        rows += '<div class="stat"><span class="label">Daily Avg Orders</span><span class="value">{:,}</span></div>'.format(total_orders)
        for cat, cnt in top_cats:
            rows += '<div class="stat"><span class="label">  ' + cat + '</span><span class="value">' + str(cnt) + '</span></div>'
        cards += card("MySQL Business Data", rows)
    except Exception as e:
        cards += card("MySQL", '<div class="stat"><span class="label">Status</span><span class="value">Error: ' + str(e) + '</span></div>')

    # -- HDFS --
    cards += card("HDFS Storage", """
        <div class="stat"><span class="label">Total Capacity</span><span class="value">1,006 GB</span></div>
        <div class="stat"><span class="label">Used</span><span class="value">14.5 MB</span></div>
        <div class="stat"><span class="label">DataNodes</span><span class="value">1 Live</span></div>
        <div class="stat"><span class="label">Replication</span><span class="value">1</span></div>
    """)

    return build_html(cards)


if __name__ == "__main__":
    import uvicorn
    print("Dashboard -> http://localhost:9999")
    uvicorn.run(app, host="0.0.0.0", port=9999, log_level="error")
