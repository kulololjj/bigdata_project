# 🚀 Big Data Pipeline — 电商实时数据处理平台

> 一套可在本地运行的完整大数据架构，覆盖 **数据采集 → 消息队列 → 流批计算 → 数仓存储 → 调度编排 → BI 缓存** 全链路。

[![Stack](https://img.shields.io/badge/stack-8%20components-blue)](.) [![Status](https://img.shields.io/badge/status-running-brightgreen)](.) [![Python](https://img.shields.io/badge/python-3.13-blue)](.)

---

## 架构图

```
                        ┌──────────────────────────────────────────────────────────┐
                        │                    Airflow (调度编排)                     │
                        │              http://localhost:8082 (admin/admin)          │
                        └──────────────────────────────────────────────────────────┘
                                                    │
            ┌───────────────────────────────────────┼───────────────────────────────┐
            │                                       │                               │
   ┌────────▼────────┐                    ┌────────▼────────┐              ┌───────▼───────┐
   │   Data Source    │                    │  PySpark 3.5    │              │    MySQL 8.0  │
   │  (CSV/API/DB)    │──── JSON ────►    │  (流处理+批处理)  │── Parquet ──►│  (业务数据库)  │
   └────────┬────────┘                    └────────┬────────┘              │  :3306        │
            │                                     │                        └───────────────┘
   ┌────────▼────────┐              ┌─────────────┼─────────────┐
   │  Kafka Broker    │              │             │             │
   │  (消息队列)       │              │             │             │
   │  :9093 (external)│              │             │             │
   └─────────────────┘              │             │             │
                            ┌───────▼──────┐ ┌────▼─────┐ ┌────▼──────────┐
                            │  HDFS :9870  │ │  Hive    │ │  Redis :6379  │
                            │  (数据湖)     │ │  (数仓)   │ │  (缓存/排行榜) │
                            │  副本数=1     │ │  :10000  │ │                │
                            └──────────────┘ └──────────┘ └────────────────┘
                                     │              │
                            ┌────────▼──────────────▼────────┐
                            │  PostgreSQL :5432               │
                            │  (Hive Metastore 元数据库)       │
                            └────────────────────────────────┘
```

---

## 技术栈

| 层级 | 组件 | 版本 | 端口 | 用途 |
|------|------|------|------|------|
| **存储** | HDFS | 3.x | 9870 | 分布式文件系统，数据湖 |
| **消息** | Kafka | 3.9 | 9092/9093 | 削峰填谷，解耦数据流 |
| **计算** | PySpark | 3.5.0 | - | 流批一体计算引擎 |
| **数仓** | Hive | 4.0 | 10000 | SQL on Hadoop，分层建模 |
| **元数据** | PostgreSQL | 15 | 5432 | Hive Metastore |
| **业务库** | MySQL | 8.0 | 3306 | 模拟真实业务数据库 |
| **缓存** | Redis | 7 | 6379 | 实时排行榜、Dashboard 缓存 |
| **调度** | Airflow | 2.10 | 8082 | DAG 编排，每小时自动调度 |
| **语言** | Python | 3.13 | - | 全部脚本 + Spark API |

---

## 快速开始

### 环境要求
- Docker Desktop + WSL2
- 8GB+ 可用内存
- Python 3.11+ (conda)

### 一键启动

```bash
cd ~/bigdata-project

# 1. 启动全部集群（8 个容器，~4GB 内存）
make start

# 2. 查看状态
make status

# 3. 查看所有 Web UI
make urls
```

### Web UI

| 服务 | 地址 | 账号 |
|------|------|------|
| HDFS NameNode | http://localhost:9870 | - |
| Airflow | http://localhost:8082 | admin/admin |
| Kafka | localhost:9093 | - |
| HiveServer2 | jdbc:hive2://localhost:10000 | - |
| MySQL | localhost:3306 | spark/spark123 |
| Redis | localhost:6379 | - |
| PostgreSQL | localhost:5432 | hive/hivepass |

---

## 数据流 Pipeline

### 1. 批处理 Pipeline（一键跑通）
```bash
make demo
# 或
python3 scripts/full_pipeline_demo.py
```

```
CSV(100K条) → Spark ETL → DWD明细层 → DWS汇总层 → ADS应用层
                                    ↓
                              5 大核心指标:
                              ├─ PV/UV 统计
                              ├─ 转化漏斗（浏览→加购→购买）
                              ├─ 品类销售额 Top10
                              ├─ 用户次日留存率
                              └─ 31 省购买力排名
```

### 2. 实时流 Pipeline
```bash
conda activate base
python3 scripts/kafka_streaming_demo.py all --count 3000 --rate 200 --bootstrap localhost:9093
```

```
Data Generator → Kafka(events) → Spark Structured Streaming → 实时聚合 → Parquet
  (200条/秒)       (persisted)         (5秒微批次)            (控制台)    (HDFS)
```

### 3. MySQL + Redis 集成
```bash
python3 scripts/spark_mysql_redis_demo.py
```

```
Spark → MySQL (写入订单)
MySQL → Spark (读取分析)
Spark → MySQL (回写报表)
Spark → Redis (排行榜缓存)
```

### 4. Airflow 调度 (全自动)
```bash
# Airflow 运行在宿主机
export AIRFLOW_HOME=~/bigdata-project/airflow-host
export PATH=~/miniconda3/envs/airflow/bin:$PATH
airflow dags unpause ecommerce_etl_pipeline
airflow dags trigger ecommerce_etl_pipeline
```

```
每小时自动执行:
  generate_data ──→ spark_batch ──→ refresh_hive ──→ compute_reports ──→ quality_check
```

---

## 数仓分层（ODS → DWD → DWS → ADS）

```
ADS (应用层)  ← ads_daily_summary, ads_top_categories, ads_province_sales, ads_user_retention
  ↑
DWS (汇总层)  ← dws_user_day: 用户日粒度 PV/购买/消费/会话
  ↑
DWD (明细层)  ← dwd_events: 清洗后的事件明细，is_purchase/is_add_cart 标签
  ↑
ODS (贴源层)  ← ods_events: 原始日志直接映射，按日期分区 Parquet 存储
```

---

## 项目结构

```
bigdata-project/
├── README.md                       ← 你在看这个
├── docker-compose.yml              ← 8 容器集群定义
├── Makefile                        ← 快捷命令
├── setup.sh                        ← 一键安装脚本
│
├── config/
│   ├── core-site.xml               ← Hadoop 配置
│   ├── hdfs-site.xml               ← HDFS 配置 (副本数=1)
│   ├── hive-site.xml               ← Hive Metastore 连接配置
│   ├── mysql_init.sql              ← MySQL 建表语句
│   └── postgresql-42.7.3.jar       ← PostgreSQL JDBC 驱动
│
├── scripts/
│   ├── data_generator.py            ← 电商日志生成器 (batch/kafka 双模式)
│   ├── streaming_etl.py             ← Kafka → Spark → HDFS 实时 ETL
│   ├── batch_analysis.py            ← 5 大指标批处理分析
│   ├── full_pipeline_demo.py        ← 一键全流程 Demo
│   ├── kafka_streaming_demo.py      ← Kafka 实时流 Demo (Producer + Consumer)
│   ├── spark_mysql_redis_demo.py    ← Spark ↔ MySQL ↔ Redis 集成 Demo
│   └── hive_ddl.sql                 ← ODS→DWD→DWS→ADS 建表 SQL
│
├── dags/
│   └── etl_pipeline.py              ← Airflow DAG (5 任务全链路编排)
│
└── data/
    ├── events_10k.csv               ← 测试数据样例
    └── reports/                     ← 分析报表输出
```

---

## 常用命令

```bash
make start          # 启动全部集群
make stop           # 停止全部
make status         # 查看服务状态
make urls           # 显示所有 Web UI 地址
make demo           # 运行全流程 Demo
make clean          # 清理数据

# 单独启动
make kafka-start    # 启动 Kafka（本地二进制）
make airflow-start  # 启动 Airflow

# 测试
make test-gen       # 测试数据生成器
make test-kafka     # 测试 Kafka 连通性
make test-hdfs      # 测试 HDFS
make test-hive      # 测试 Hive
make test-spark     # 测试 Spark
make test-airflow   # 测试 Airflow
```

---

## 内存预算

| 容器 | 内存 |
|------|------|
| HDFS NameNode | 768 MB |
| HDFS DataNode | 768 MB |
| Kafka Broker | 768 MB |
| Hive Metastore | 768 MB |
| HiveServer2 | 768 MB |
| PostgreSQL | 256 MB |
| MySQL | 384 MB |
| Redis | 192 MB |
| Airflow (Docker) | 512 MB |
| **总计** | **~5 GB** |

WSL 建议配置 8GB+ 内存（在 `C:\Users\<user>\.wslconfig` 中设置）。

---

## FAQ

**Q: 数据会丢吗？**
A: 不会。Kafka 数据保留 7 天，HDFS/MySQL/Redis/PostgreSQL 全部挂载宿主机 volume，Docker 重启不丢。

**Q: 能接真实数据吗？**
A: 能。Spark 原生支持 CSV/JSON/Parquet/JDBC/Kafka/Avro/Delta/Iceberg 等格式，改一行代码即可切换数据源。

**Q: 为什么是单节点？**
A: 学习目的。生产环境将 HDFS 副本数改为 3，加 Kafka 多 Broker，Spark 用 YARN/K8s 集群模式即可。

**Q: 怎么扩展？**
A: `docker-compose.yml` 中修改 `deploy.replicas` 或增加 worker 节点，Spark 改为 `spark://master:7077` 集群模式。

---

## 面试可讲

- **架构设计**：为什么选 Kafka 做缓冲层、Hive 做数仓分层、Redis 做查询加速
- **数据量**：模拟 100 万条，可扩展到 TB 级（Spark 原生支持分区并行）
- **踩坑经历**：Docker 网络隔离 → Kafka Dual Listener、Hive Metastore PostgreSQL 迁移、Airflow Scheduler PATH 问题
- **指标产出**：PV/UV、转化漏斗、留存分析、地域分布、品类排行

---

## License

MIT

---

🤖 Built with [Claude Code](https://claude.com/claude-code)
