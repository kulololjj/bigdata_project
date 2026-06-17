# ============================================================
# Big Data Pipeline — 快捷命令
# 架构: Docker(HDFS+PG) + 本地(Spark+Kafka+Airflow)
# ============================================================

KAFKA_HOME := $(PWD)/kafka
AIRFLOW_HOME := $(PWD)/airflow

.PHONY: help start stop status clean test-gen \
        kafka-start kafka-stop airflow-start airflow-stop \
        demo urls

help: ## 显示所有可用命令
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-22s\033[0m %s\n", $$1, $$2}'

# ============================================================
# 基础设施
# ============================================================

start: ## 启动 HDFS + PostgreSQL
	@echo "🚀 Starting HDFS + PostgreSQL..."
	docker compose up -d
	@for i in $$(seq 1 20); do \
		curl -s http://localhost:9870 > /dev/null 2>&1 && break; \
		sleep 2; \
	done
	@echo "✅ HDFS: http://localhost:9870"
	@make status

stop: ## 停止所有服务
	@echo "🛑 Stopping HDFS/PostgreSQL..."
	docker compose down
	@make kafka-stop 2>/dev/null || true
	@echo "✅ All stopped"

status: ## 查看服务状态
	@echo "📊 HDFS + PostgreSQL:"
	@docker compose ps --format "  {{.Name}}  {{.Status}}  {{.Ports}}" 2>/dev/null
	@echo ""
	@echo "📨 Kafka: $$(curl -s localhost:9092 > /dev/null 2>&1 && echo 'running' || echo 'stopped')"
	@echo "🌬️  Airflow: $$(curl -s localhost:8082/health > /dev/null 2>&1 && echo 'running' || echo 'stopped')"

# ============================================================
# HDFS
# ============================================================

hdfs-ls: ## 查看 HDFS 根目录
	docker exec hdfs-namenode hdfs dfs -ls -R / 2>/dev/null | head -30

hdfs-init: ## 初始化 HDFS 工作目录
	docker exec hdfs-namenode hdfs dfs -mkdir -p /data /warehouse /checkpoints /user

# ============================================================
# Kafka
# ============================================================

kafka-start: ## 启动本地 Kafka (KRaft 模式)
	@if [ ! -d "$(KAFKA_HOME)" ]; then \
		echo "❌ Kafka not installed. Run: bash setup.sh"; \
		exit 1; \
	fi
	@echo "📨 Starting Kafka..."
	@cd $(KAFKA_HOME) && \
		KAFKA_CLUSTER_ID=$$(bin/kafka-storage.sh random-uuid 2>/dev/null || echo "bigdata-cluster") && \
		bin/kafka-storage.sh format --cluster-id=$$KAFKA_CLUSTER_ID \
			--config config/kraft/server.properties --ignore-formatted > /dev/null 2>&1 && \
		bin/kafka-server-start.sh config/kraft/server.properties > /tmp/kafka.log 2>&1 &
	@sleep 5
	@echo "✅ Kafka started (localhost:9092)"

kafka-stop: ## 停止 Kafka
	@if [ -d "$(KAFKA_HOME)" ]; then \
		cd $(KAFKA_HOME) && bin/kafka-server-stop.sh 2>/dev/null; \
	fi
	@echo "✅ Kafka stopped"

kafka-topic: ## 创建 Kafka topic
	@cd $(KAFKA_HOME) && bin/kafka-topics.sh --create \
		--bootstrap-server localhost:9092 \
		--topic events --partitions 2 --replication-factor 1 2>/dev/null \
		|| bin/kafka-topics.sh --list --bootstrap-server localhost:9092

# ============================================================
# Airflow
# ============================================================

airflow-start: ## 启动 Airflow Standalone
	@echo "🌬️   Starting Airflow..."
	@mkdir -p $(AIRFLOW_HOME)/dags
	@cp dags/*.py $(AIRFLOW_HOME)/dags/ 2>/dev/null || true
	@export AIRFLOW_HOME=$(AIRFLOW_HOME) && \
		airflow db init 2>/dev/null && \
		airflow users create --username admin --firstname Admin \
			--lastname User --role Admin --email admin@example.com \
			--password admin 2>/dev/null && \
		airflow webserver -p 8082 -D > /tmp/airflow-web.log 2>&1 && \
		airflow scheduler -D > /tmp/airflow-sched.log 2>&1
	@sleep 3
	@echo "✅ Airflow: http://localhost:8082 (admin/admin)"

airflow-stop: ## 停止 Airflow
	@cat /tmp/airflow-webserver.pid 2>/dev/null | xargs kill 2>/dev/null || true
	@cat /tmp/airflow-scheduler.pid 2>/dev/null | xargs kill 2>/dev/null || true
	@echo "✅ Airflow stopped"

# ============================================================
# 数据生成与测试
# ============================================================

test-gen: ## 测试数据生成（10条控制台）
	python3 scripts/data_generator.py console --count 10

gen-batch: ## 生成 100 万条 CSV
	@mkdir -p data
	python3 scripts/data_generator.py batch --count 1000000 --output data/events_1m.csv

gen-stream: ## 实时发送数据到 Kafka
	python3 scripts/data_generator.py kafka --rate 100 --bootstrap-server localhost:9092

gen-kafka-batch: ## 发送 1 万条到 Kafka
	python3 scripts/data_generator.py kafka --count 10000 --bootstrap-server localhost:9092

# ============================================================
# Spark 作业
# ============================================================

spark-streaming: ## 启动 Spark Streaming ETL
	spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
		scripts/streaming_etl.py localhost:9092 events

spark-batch: ## 运行 Spark 批处理分析
	spark-submit scripts/batch_analysis.py \
		--input data/events_1m.csv \
		--output data/reports

# ============================================================
# 全流程演示
# ============================================================

demo: start kafka-start ## 演示完整 pipeline
	@echo ""
	@echo "============================================"
	@echo "  🎯 Demo: Kafka → Spark → HDFS"
	@echo "============================================"
	@echo ""
	@echo "1️⃣  Initializing..."
	@make hdfs-init
	@make kafka-topic
	@echo ""
	@echo "2️⃣  Generating data to Kafka..."
	python3 scripts/data_generator.py kafka --count 5000 --bootstrap-server localhost:9092
	sleep 3
	@echo ""
	@echo "3️⃣  Running Spark batch analysis..."
	spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
		scripts/batch_analysis.py
	@echo ""
	@echo "🎉 Demo complete!"
	@make urls

# ============================================================
# 清理
# ============================================================

clean: stop ## 清理所有数据和容器
	@echo "🧹 Cleaning..."
	rm -rf data/events*.csv data/reports 2>/dev/null || true
	docker compose down -v
	@echo "✅ Clean"

clean-all: clean ## 彻底清理（含 Kafka 和 Airflow）
	rm -rf $(KAFKA_HOME) $(AIRFLOW_HOME) /tmp/kafka.log /tmp/airflow-*.log
	@echo "✅ All cleaned"

# ============================================================
# UI 地址
# ============================================================

urls: ## 显示所有 Web UI 地址
	@echo "============================================"
	@echo "  📂 HDFS NameNode:  http://localhost:9870"
	@echo "  ⚡ Spark UI:       http://localhost:4040  (作业运行时)"
	@echo "  📨 Kafka:          localhost:9092"
	@echo "  🌬️  Airflow:        http://localhost:8082  (admin/admin)"
	@echo "  🗄️  PostgreSQL:     localhost:5432 (hive/hivepass/metastore)"
	@echo "============================================"
