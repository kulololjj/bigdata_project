#!/bin/bash
# ============================================================
# Big Data Pipeline — 一键安装脚本
# 用法: bash setup.sh
# ============================================================
set -e

BIGDATA_HOME="$(cd "$(dirname "$0")" && pwd)"
echo "============================================"
echo "  Big Data Pipeline - Environment Setup"
echo "  Location: $BIGDATA_HOME"
echo "============================================"

# ---- 1. 确认 Java ----
echo ""
echo "[1/5] Checking Java..."
if ! java -version 2>&1 | grep -q "11"; then
    echo "ERROR: Java 11 required. Install with:"
    echo "  conda install -c conda-forge openjdk=11"
    echo "  or download from https://adoptium.net/"
    exit 1
fi
echo "  ✅ Java: $(java -version 2>&1 | head -1)"

# ---- 2. 安装 Python 包 ----
echo ""
echo "[2/5] Installing Python packages..."
PIP="${HOME}/miniconda3/bin/pip"
if [ ! -f "$PIP" ]; then
    PIP="pip3"
fi

$PIP install --quiet \
    pyspark==3.5.0 \
    kafka-python \
    apache-airflow \
    pandas \
    pyarrow
echo "  ✅ Python packages installed"

# ---- 3. 安装 Kafka (本地) ----
echo ""
echo "[3/5] Installing Kafka locally..."
KAFKA_VERSION="3.9.0"
KAFKA_DIR="$BIGDATA_HOME/kafka"
SCALA_VERSION="2.13"

if [ ! -f "$KAFKA_DIR/bin/kafka-server-start.sh" ]; then
    KAFKA_TGZ="kafka_${SCALA_VERSION}-${KAFKA_VERSION}.tgz"
    KAFKA_URL="https://archive.apache.org/dist/kafka/${KAFKA_VERSION}/${KAFKA_TGZ}"

    echo "  Downloading Kafka $KAFKA_VERSION ..."
    curl -L -o "/tmp/${KAFKA_TGZ}" "$KAFKA_URL" --progress-bar
    mkdir -p "$KAFKA_DIR"
    tar xzf "/tmp/${KAFKA_TGZ}" -C "$KAFKA_DIR" --strip-components=1
    rm "/tmp/${KAFKA_TGZ}"
    echo "  ✅ Kafka installed to $KAFKA_DIR"
else
    echo "  ✅ Kafka already installed at $KAFKA_DIR"
fi

# ---- 4. 启动 HDFS ----
echo ""
echo "[4/5] Starting HDFS..."
cd "$BIGDATA_HOME"
docker compose up -d
echo "  Waiting for HDFS to be ready..."
for i in $(seq 1 30); do
    if curl -s http://localhost:9870 > /dev/null 2>&1; then
        echo "  ✅ HDFS is ready!"
        break
    fi
    sleep 2
done

# 创建 HDFS 工作目录
docker exec hdfs-namenode hdfs dfs -mkdir -p /data /warehouse /checkpoints /user 2>/dev/null || true
echo "  ✅ HDFS directories created (/data, /warehouse, /checkpoints)"

# ---- 5. 初始化 Airflow ----
echo ""
echo "[5/5] Initializing Airflow..."
export AIRFLOW_HOME="$BIGDATA_HOME/airflow"
mkdir -p "$AIRFLOW_HOME/dags"

# 复制 DAG
cp "$BIGDATA_HOME/dags/etl_pipeline.py" "$AIRFLOW_HOME/dags/" 2>/dev/null || true

# 初始化 Airflow DB (独立模式)
airflow db init 2>/dev/null || $PIP run airflow db init 2>/dev/null || echo "  ⚠️  Airflow init skipped (will init on first run)"

echo ""
echo "============================================"
echo "  ✅ Setup Complete!"
echo ""
echo "  Quick Start:"
echo "    cd $BIGDATA_HOME"
echo "    make start      # Start HDFS"
echo "    make kafka-start # Start Kafka"
echo "    make airflow-start # Start Airflow"
echo "    make demo       # Run demo pipeline"
echo "    make urls       # Show all UIs"
echo "============================================"
