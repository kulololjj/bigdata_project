#!/bin/bash
# Kafka KRaft 模式一键启动
KAFKA_DIR="$(cd "$(dirname "$0")" && pwd)/kafka"

if [ ! -f "$KAFKA_DIR/bin/kafka-server-start.sh" ]; then
    echo "❌ Kafka not found at $KAFKA_DIR"
    echo "Run: bash setup.sh"
    exit 1
fi

cd "$KAFKA_DIR"

# 1. 生成 Cluster ID
CLUSTER_ID=$(bin/kafka-storage.sh random-uuid 2>/dev/null || echo "bigdata-cluster-001")
echo "Cluster ID: $CLUSTER_ID"

# 2. 创建 KRaft 配置（如果不存在）
if [ ! -f config/kraft/server.properties ]; then
    cp config/kraft/reconfig-server.properties config/kraft/server.properties 2>/dev/null || true
fi

# 生成最小化 KRaft 配置
cat > config/kraft/server.properties << 'EOF'
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9093
listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093
advertised.listeners=PLAINTEXT://localhost:9092
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
log.dirs=/tmp/kafka-logs
num.partitions=2
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
EOF

echo "KRaft config written."

# 3. 格式化存储
bin/kafka-storage.sh format --cluster-id="$CLUSTER_ID" \
    --config config/kraft/server.properties --ignore-formatted 2>&1 | tail -2

# 4. 启动 Kafka
echo ""
echo "🚀 Starting Kafka..."
bin/kafka-server-start.sh config/kraft/server.properties > /tmp/kafka.log 2>&1 &
KAFKA_PID=$!
echo "Kafka PID: $KAFKA_PID"

# 5. 等待就绪
echo "Waiting for Kafka to be ready..."
for i in $(seq 1 30); do
    if bin/kafka-topics.sh --bootstrap-server localhost:9092 --list > /dev/null 2>&1; then
        echo "✅ Kafka is ready!"
        bin/kafka-topics.sh --bootstrap-server localhost:9092 --create \
            --topic events --partitions 2 --replication-factor 1 2>/dev/null || true
        echo "✅ Topic 'events' created"
        exit 0
    fi
    sleep 2
done

echo "❌ Kafka failed to start. Check /tmp/kafka.log"
exit 1
