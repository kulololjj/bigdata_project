-- ============================================================
-- Hive 数仓建表 — 电商用户行为分析
-- 分层: ODS → DWD → DWS → ADS
-- ============================================================

-- 创建数据库
CREATE DATABASE IF NOT EXISTS ecommerce
  COMMENT '电商用户行为数据仓库'
  LOCATION 'hdfs://namenode:8020/warehouse/ecommerce.db';

USE ecommerce;

-- ============================================================
-- ODS 层 — 贴源层（直接映射原始数据）
-- ============================================================
CREATE EXTERNAL TABLE IF NOT EXISTS ods_events (
    event_id    STRING,
    user_id     INT,
    event_type  STRING,
    product_id  INT,
    category    STRING,
    price       DOUBLE,
    event_ts    TIMESTAMP,
    session_id  STRING,
    device      STRING,
    province    STRING
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/data/events'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- 自动分区发现
MSCK REPAIR TABLE ods_events;

-- ============================================================
-- DWD 层 — 明细层（清洗 + 维度丰富）
-- ============================================================
CREATE TABLE IF NOT EXISTS dwd_events (
    event_id    STRING,
    user_id     INT,
    event_type  STRING,
    product_id  INT,
    category    STRING,
    price       DOUBLE,
    event_ts    TIMESTAMP,
    event_hour  INT,
    session_id  STRING,
    device      STRING,
    province    STRING,
    is_purchase BOOLEAN,
    is_add_cart BOOLEAN
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- 从 ODS 清洗数据
INSERT OVERWRITE TABLE dwd_events PARTITION (event_date)
SELECT
    event_id,
    user_id,
    event_type,
    product_id,
    category,
    price,
    event_ts,
    HOUR(event_ts) AS event_hour,
    session_id,
    device,
    province,
    (event_type = 'purchase')  AS is_purchase,
    (event_type = 'add_cart')  AS is_add_cart,
    event_date
FROM ods_events
WHERE event_type IN ('page_view', 'add_cart', 'purchase', 'search')
  AND device IN ('mobile', 'web', 'app')
  AND price > 0;

-- ============================================================
-- DWS 层 — 汇总层（用户日粒度聚合）
-- ============================================================
CREATE TABLE IF NOT EXISTS dws_user_day (
    user_id        INT,
    event_date     STRING,
    pv             BIGINT,
    add_cart_cnt   BIGINT,
    purchase_cnt   BIGINT,
    total_spent    DOUBLE,
    session_cnt    BIGINT,
    device_list    STRING,
    province       STRING
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET;

INSERT OVERWRITE TABLE dws_user_day PARTITION (event_date)
SELECT
    user_id,
    COUNT(*)                                                                      AS pv,
    SUM(CASE WHEN event_type = 'add_cart'  THEN 1 ELSE 0 END)                     AS add_cart_cnt,
    SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END)                      AS purchase_cnt,
    SUM(CASE WHEN event_type = 'purchase' THEN price ELSE 0 END)                  AS total_spent,
    COUNT(DISTINCT session_id)                                                     AS session_cnt,
    COLLECT_SET(device)                                                            AS device_list,
    FIRST_VALUE(province) OVER (PARTITION BY user_id, event_date ORDER BY event_ts) AS province  -- 修正: 加上 OVER 子句
FROM dwd_events
GROUP BY user_id, event_date, province, event_ts;

-- ============================================================
-- ADS 层 — 应用层（可直接查询）
-- ============================================================

-- 1. 每日 PV/UV 汇总
CREATE TABLE IF NOT EXISTS ads_daily_summary (
    report_date    STRING,
    pv             BIGINT,
    uv             BIGINT,
    sessions       BIGINT,
    avg_pv_user    DOUBLE
)
STORED AS PARQUET;

INSERT INTO ads_daily_summary
SELECT
    event_date AS report_date,
    COUNT(*) AS pv,
    COUNT(DISTINCT user_id) AS uv,
    COUNT(DISTINCT session_id) AS sessions,
    ROUND(COUNT(*) / COUNT(DISTINCT user_id), 2) AS avg_pv_user
FROM dwd_events
GROUP BY event_date;

-- 2. 热门品类 Top10
CREATE TABLE IF NOT EXISTS ads_top_categories (
    category     STRING,
    total_sales  DOUBLE,
    order_count  BIGINT,
    avg_price    DOUBLE
)
STORED AS PARQUET;

INSERT INTO ads_top_categories
SELECT
    category,
    SUM(price) AS total_sales,
    COUNT(*) AS order_count,
    ROUND(AVG(price), 2) AS avg_price
FROM dwd_events
WHERE is_purchase = TRUE
GROUP BY category
ORDER BY total_sales DESC
LIMIT 10;

-- 3. 地域购买力
CREATE TABLE IF NOT EXISTS ads_province_sales (
    province         STRING,
    total_sales      DOUBLE,
    orders           BIGINT,
    buyers           BIGINT,
    avg_order_value  DOUBLE
)
STORED AS PARQUET;

INSERT INTO ads_province_sales
SELECT
    province,
    SUM(price) AS total_sales,
    COUNT(*) AS orders,
    COUNT(DISTINCT user_id) AS buyers,
    ROUND(AVG(price), 2) AS avg_order_value
FROM dwd_events
WHERE is_purchase = TRUE
GROUP BY province
ORDER BY total_sales DESC;

-- 4. 用户留存
CREATE TABLE IF NOT EXISTS ads_user_retention (
    event_date       STRING,
    active_users     BIGINT,
    retained_day2    BIGINT,
    retention_rate   DOUBLE
)
STORED AS PARQUET;

-- ============================================================
-- 验证查询
-- ============================================================
-- SELECT * FROM ads_daily_summary LIMIT 5;
-- SELECT * FROM ads_top_categories;
-- SELECT * FROM ads_province_sales LIMIT 5;
-- SELECT COUNT(*) FROM ods_events;
