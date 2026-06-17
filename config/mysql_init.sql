-- MySQL 电商业务库初始化
CREATE TABLE IF NOT EXISTS orders (
    order_id    VARCHAR(36) PRIMARY KEY,
    user_id     INT NOT NULL,
    product_id  INT NOT NULL,
    category    VARCHAR(50),
    price       DECIMAL(10,2),
    province    VARCHAR(50),
    device      VARCHAR(20),
    created_at  DATETIME NOT NULL,
    INDEX idx_user (user_id),
    INDEX idx_date (created_at),
    INDEX idx_category (category)
);

CREATE TABLE IF NOT EXISTS users (
    user_id     INT PRIMARY KEY,
    name        VARCHAR(100),
    province    VARCHAR(50),
    reg_date    DATE
);

CREATE TABLE IF NOT EXISTS daily_stats (
    stat_date   DATE PRIMARY KEY,
    pv          BIGINT,
    uv          BIGINT,
    total_sales DECIMAL(12,2),
    orders      INT
);

-- 验证
SELECT 'MySQL initialized: ecommerce DB ready' AS status;
