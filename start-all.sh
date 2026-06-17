#!/bin/bash
# ============================================================
# Big Data Pipeline — 一键启动
# 用法: bash start-all.sh
# ============================================================
set -e

BIGDATA_HOME="$(cd "$(dirname "$0")" && pwd)"
cd "$BIGDATA_HOME"

echo "╔══════════════════════════════════════════╗"
echo "║  🚀 Big Data Pipeline — 一键启动        ║"
echo "╚══════════════════════════════════════════╝"
echo ""

# ── 1. Docker 集群 ──
echo "[1/5] 启动 Docker 集群 (HDFS + Kafka + Hive + MySQL + Redis + PG)..."
docker compose up -d 2>&1 | tail -3

# 等待关键服务就绪
echo "  等待 HDFS 就绪..."
for i in $(seq 1 30); do
    curl -s http://localhost:9870 > /dev/null 2>&1 && break
    sleep 2
done
echo "  ✅ HDFS:   http://localhost:9870"
echo "  ✅ Kafka:  localhost:9093"
echo "  ✅ MySQL:  localhost:3306"
echo "  ✅ Redis:  localhost:6379"

# ── 2. RAG Bridge API (:8001) ──
echo ""
echo "[2/5] 启动 AI 数据分析 API (:8001)..."
if curl -s http://localhost:8001/health > /dev/null 2>&1; then
    echo "  ✅ 已在运行"
else
    nohup python3 rag-bridge/api.py > /tmp/rag-bridge.log 2>&1 &
    sleep 3
    echo "  ✅ http://localhost:8001/docs"
fi

# ── 3. Gateway (:8002) ──
echo ""
echo "[3/5] 启动 AI 网关 (:8002)..."
if curl -s http://localhost:8002/health > /dev/null 2>&1; then
    echo "  ✅ 已在运行"
else
    nohup python3 rag-bridge/gateway.py > /tmp/gateway.log 2>&1 &
    sleep 2
    echo "  ✅ http://localhost:8002/ask"
fi

# ── 4. Dashboard (:9999) ──
echo ""
echo "[4/5] 启动实时 Dashboard (:9999)..."
if curl -sI http://localhost:9999 > /dev/null 2>&1; then
    echo "  ✅ 已在运行"
else
    nohup python3 scripts/dashboard.py > /tmp/dashboard.log 2>&1 &
    sleep 2
    echo "  ✅ http://localhost:9999"
fi

# ── 5. Airflow (宿主机) ──
echo ""
echo "[5/5] 启动 Airflow 调度..."
export AIRFLOW_HOME="$BIGDATA_HOME/airflow-host"
export PATH="$HOME/miniconda3/envs/airflow/bin:$HOME/.local/bin:$PATH"

if curl -s http://localhost:8082/health > /dev/null 2>&1; then
    echo "  ✅ 已在运行"
else
    # 确保 DAG 是最新的
    mkdir -p "$AIRFLOW_HOME/dags"
    cp "$BIGDATA_HOME/dags/etl_pipeline.py" "$AIRFLOW_HOME/dags/" 2>/dev/null || true

    airflow webserver -p 8082 -D > /tmp/airflow-web.log 2>&1
    airflow scheduler -D > /tmp/airflow-sched.log 2>&1
    sleep 3
    echo "  ✅ http://localhost:8082 (admin/admin)"
fi

# ── 汇总 ──
echo ""
echo "╔══════════════════════════════════════════╗"
echo "║  ✅ 全部启动完成！                      ║"
echo "╠══════════════════════════════════════════╣"
echo "║                                          ║"
echo "║  📂 HDFS       http://localhost:9870     ║"
echo "║  ⚡ Spark      本地模式 (自动)           ║"
echo "║  📨 Kafka      localhost:9093            ║"
echo "║  🗄️  MySQL      localhost:3306            ║"
echo "║  💾 Redis      localhost:6379            ║"
echo "║  📊 Hive       localhost:10000           ║"
echo "║  🌬️  Airflow    http://localhost:8082     ║"
echo "║  🤖 AI 分析    http://localhost:8001/docs║"
echo "║  🔀 AI 网关    http://localhost:8002/ask ║"
echo "║  📈 Dashboard  http://localhost:9999     ║"
echo "║                                          ║"
echo "║  停止: bash stop-all.sh                 ║"
echo "╚══════════════════════════════════════════╝"
