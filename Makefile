# ============================================================
# Big Data Pipeline — 快捷命令
# 用法: make <target>
# ============================================================

.PHONY: help start-all stop-all start stop status clean \
        hdfs-ls hdfs-init kafka-start kafka-stop kafka-topic \
        airflow-start airflow-stop test-gen gen-batch gen-stream \
        spark-streaming spark-batch demo clean-all urls

help: ## 显示所有可用命令
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-22s\033[0m %s\n", $$1, $$2}'

start-all: ## 🚀 一键启动全部服务
	@bash start-all.sh

stop-all: ## 🛑 一键停止全部服务
	@bash stop-all.sh

# ============================================================
# Docker 集群
# ============================================================
start: ## 启动 Docker 集群 (HDFS+Kafka+Hive+MySQL+Redis+PG)
	@echo "🚀 Starting Docker cluster..."
	docker compose up -d
	@for i in $$(seq 1 20); do \
		curl -s http://localhost:9870 > /dev/null 2>&1 && break; \
		sleep 2; \
	done
	@echo "✅ Cluster ready"
	@make status

stop: ## 停止 Docker 集群
	@echo "🛑 Stopping..."
	docker compose stop
	@echo "✅ Stopped"

status: ## 查看集群状态
	@docker compose ps --format "table {{.Name}}\t{{.Status}}" 2>/dev/null

hdfs-ls: ## 查看 HDFS 目录
	docker exec hdfs-namenode hdfs dfs -ls -R / 2>/dev/null | head -30

hdfs-init: ## 初始化 HDFS 工作目录
	docker exec hdfs-namenode hdfs dfs -mkdir -p /data /warehouse /checkpoints /user

kafka-topic: ## 创建 Kafka topic
	docker exec kafka-broker /opt/kafka/bin/kafka-topics.sh --create \
		--bootstrap-server localhost:9093 --topic events \
		--partitions 2 --replication-factor 1 2>/dev/null || true

# ============================================================
# 数据
# ============================================================
test-gen: ## 测试数据生成器
	python3 scripts/data_generator.py console --count 10

gen-batch: ## 生成 100 万条 CSV
	@mkdir -p data
	python3 scripts/data_generator.py batch --count 1000000 --output data/events_1m.csv

gen-stream: ## 实时发送数据到 Kafka
	python3 scripts/data_generator.py kafka --rate 100 --bootstrap-server localhost:9093

# ============================================================
# Spark / Pipeline
# ============================================================
spark-batch: ## 运行 Spark 批处理分析
	python3 scripts/batch_analysis.py

spark-streaming: ## Kafka → Spark Streaming Demo
	python3 scripts/kafka_streaming_demo.py all --count 5000 --rate 200 --bootstrap localhost:9093

spark-mysql-redis: ## Spark ↔ MySQL ↔ Redis 集成 Demo
	python3 scripts/spark_mysql_redis_demo.py

demo: ## 🎯 跑全流程 Demo (批处理)
	python3 scripts/full_pipeline_demo.py

# ============================================================
# AI 分析
# ============================================================
ai-start: ## 启动 AI 数据分析 API
	@nohup python3 rag-bridge/api.py > /tmp/rag-bridge.log 2>&1 &
	@sleep 2 && echo "✅ http://localhost:8001/docs"

ai-gateway: ## 启动 AI 网关
	@nohup python3 rag-bridge/gateway.py > /tmp/gateway.log 2>&1 &
	@sleep 2 && echo "✅ http://localhost:8002/ask"

dash-start: ## 启动 Dashboard
	@nohup python3 scripts/dashboard.py > /tmp/dashboard.log 2>&1 &
	@sleep 2 && echo "✅ http://localhost:9999"

# ============================================================
# Airflow (宿主机)
# ============================================================
airflow-start: ## 启动 Airflow
	@export AIRFLOW_HOME=$(PWD)/airflow-host && \
	 export PATH=$$HOME/miniconda3/envs/airflow/bin:$$PATH && \
	 mkdir -p $$AIRFLOW_HOME/dags && \
	 cp dags/etl_pipeline.py $$AIRFLOW_HOME/dags/ && \
	 airflow webserver -p 8082 -D && \
	 airflow scheduler -D && \
	 echo "✅ http://localhost:8082 (admin/admin)"

airflow-stop: ## 停止 Airflow
	@pkill -f "airflow webserver" 2>/dev/null; pkill -f "airflow scheduler" 2>/dev/null
	@echo "✅ Airflow stopped"

# ============================================================
# 清理
# ============================================================
clean: ## 清理临时数据
	@rm -rf data/events*.csv data/reports/ 2>/dev/null || true
	@echo "✅ Cleaned"

clean-all: stop ## 彻底清理（含 Docker volumes）
	docker compose down -v
	@echo "✅ All cleaned"

# ============================================================
# Web UI
# ============================================================
urls: ## 显示所有 Web UI 地址
	@echo "============================================"
	@echo "  📂 HDFS        http://localhost:9870"
	@echo "  🌬️  Airflow     http://localhost:8082  (admin/admin)"
	@echo "  🤖 AI 分析     http://localhost:8001/docs"
	@echo "  🔀 AI 网关     http://localhost:8002/ask"
	@echo "  📈 Dashboard   http://localhost:9999"
	@echo "  📨 Kafka       localhost:9093"
	@echo "  🗄️  MySQL       localhost:3306 (spark/spark123)"
	@echo "  💾 Redis       localhost:6379"
	@echo "  📊 Hive        localhost:10000"
	@echo "============================================"
