#!/bin/bash
# ============================================================
# Big Data Pipeline — 一键停止
# 用法: bash stop-all.sh
# ============================================================
BIGDATA_HOME="$(cd "$(dirname "$0")" && pwd)"
cd "$BIGDATA_HOME"

echo "🛑 停止所有服务..."

# Python 微服务
pkill -f "rag-bridge/api.py" 2>/dev/null && echo "  ✅ Bridge :8001 已停止" || true
pkill -f "rag-bridge/gateway.py" 2>/dev/null && echo "  ✅ Gateway :8002 已停止" || true
pkill -f "scripts/dashboard.py" 2>/dev/null && echo "  ✅ Dashboard :9999 已停止" || true

# Airflow (宿主机)
pkill -f "airflow webserver" 2>/dev/null && echo "  ✅ Airflow webserver 已停止" || true
pkill -f "airflow scheduler" 2>/dev/null && echo "  ✅ Airflow scheduler 已停止" || true

# Kafka producer/consumer
pkill -f "kafka_streaming" 2>/dev/null && echo "  ✅ Kafka streaming 已停止" || true

# Docker 集群（保留数据）
docker compose stop 2>/dev/null
echo "  ✅ Docker 集群已停止（数据保留）"

echo ""
echo "全部停止。重启: bash start-all.sh"
