#!/usr/bin/env python3
"""
电商用户行为日志生成器
支持三种模式:
  1. batch    — 生成 CSV 文件到指定路径
  2. kafka    — 实时写入 Kafka topic
  3. console  — 打印到 stdout（调试用）

用法:
  python data_generator.py batch --count 1000000 --output /data/events.csv
  python data_generator.py kafka --count 100000 --rate 100 --bootstrap-server localhost:9092
  python data_generator.py console --count 10
"""

import argparse
import csv
import json
import os
import random
import sys
import time
import uuid
from datetime import datetime, timedelta
from io import StringIO
from typing import Optional

# ---- 模拟数据池 ----
CATEGORIES = ["电子产品", "服装", "食品", "家居", "图书"]
PROVINCES = [
    "北京", "上海", "广东", "浙江", "江苏", "四川", "湖北", "湖南",
    "福建", "山东", "河南", "河北", "辽宁", "安徽", "重庆", "天津",
    "江西", "陕西", "黑龙江", "吉林", "云南", "贵州", "广西", "山西",
    "内蒙古", "甘肃", "新疆", "海南", "宁夏", "青海", "西藏"
]
DEVICES = ["mobile", "web", "app"]
EVENT_TYPES = ["page_view", "add_cart", "purchase", "search"]
# 各事件类型权重（模拟真实分布）
EVENT_WEIGHTS = [0.55, 0.15, 0.10, 0.20]

# 产品价格范围（按类别）
CATEGORY_PRICE_RANGE = {
    "电子产品": (99, 9999),
    "服装": (29, 899),
    "食品": (5, 299),
    "家居": (49, 4999),
    "图书": (15, 199),
}


class EventGenerator:
    """电商事件生成器"""

    def __init__(self, total_users: int = 100000, seed: int = 42):
        random.seed(seed)
        self.total_users = total_users
        self._session_pool: dict[int, str] = {}  # user_id -> session_id

    def _pick_session(self, user_id: int) -> str:
        """为用户分配 session，有 30% 概率复用上一次 session"""
        if user_id in self._session_pool and random.random() < 0.3:
            return self._session_pool[user_id]
        sid = str(uuid.uuid4())
        self._session_pool[user_id] = sid
        return sid

    def generate_one(self, base_time: Optional[datetime] = None) -> dict:
        """生成一条事件"""
        if base_time is None:
            base_time = datetime.now()

        event_type = random.choices(EVENT_TYPES, weights=EVENT_WEIGHTS, k=1)[0]
        category = random.choice(CATEGORIES)
        price_min, price_max = CATEGORY_PRICE_RANGE[category]
        user_id = random.randint(1, self.total_users)

        return {
            "event_id": str(uuid.uuid4()),
            "user_id": user_id,
            "event_type": event_type,
            "product_id": random.randint(1, 50000),
            "category": category,
            "price": round(random.uniform(price_min, price_max), 2),
            "timestamp": (base_time + timedelta(seconds=random.randint(0, 86400))).isoformat(),
            "session_id": self._pick_session(user_id),
            "device": random.choice(DEVICES),
            "province": random.choice(PROVINCES),
        }

    def generate_batch(self, count: int, base_time: Optional[datetime] = None) -> list[dict]:
        return [self.generate_one(base_time) for _ in range(count)]


def write_csv(events: list[dict], filepath: str):
    """写 CSV 文件"""
    os.makedirs(os.path.dirname(filepath) or ".", exist_ok=True)
    fieldnames = list(events[0].keys())
    with open(filepath, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(events)
    size_mb = os.path.getsize(filepath) / (1024 * 1024)
    print(f"[batch]  写入 {len(events):,} 条 → {filepath} ({size_mb:.1f} MB)")


def stream_csv(events: list[dict]) -> str:
    """返回 CSV 字符串"""
    output = StringIO()
    if events:
        writer = csv.DictWriter(output, fieldnames=list(events[0].keys()))
        writer.writeheader()
        writer.writerows(events)
    return output.getvalue()


def send_to_kafka(events: list[dict], bootstrap_servers: str, topic: str = "events"):
    """发送到 Kafka"""
    try:
        from kafka import KafkaProducer
    except ImportError:
        print("[kafka]  kafka-python 未安装，请先: pip install kafka-python")
        sys.exit(1)

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks=1,
    )

    for i, event in enumerate(events):
        producer.send(topic, value=event)
        if (i + 1) % 1000 == 0:
            producer.flush()
            print(f"[kafka]  已发送 {i + 1:,}/{len(events):,} 条 → topic={topic}")

    producer.flush()
    producer.close()
    print(f"[kafka]  完成! 共发送 {len(events):,} 条到 {topic}")


def stream_to_kafka(gen: EventGenerator, bootstrap_servers: str, rate: int, topic: str = "events"):
    """持续实时发送（每秒 rate 条）"""
    try:
        from kafka import KafkaProducer
    except ImportError:
        print("[kafka]  kafka-python 未安装，请先: pip install kafka-python")
        sys.exit(1)

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks=1,
    )

    print(f"[kafka]  开始实时发送，速率 {rate} 条/秒 → topic={topic} (Ctrl+C 停止)")
    count = 0
    batch = []
    interval = 1.0 / rate if rate > 0 else 0.01

    try:
        while True:
            event = gen.generate_one()
            batch.append(event)
            count += 1

            if len(batch) >= rate:  # 每秒刷一次
                for e in batch:
                    producer.send(topic, value=e)
                producer.flush()
                print(f"[kafka]  已发送 {count:,} 条 (实时)")
                batch = []
                time.sleep(1.0)
            else:
                time.sleep(interval)
    except KeyboardInterrupt:
        for e in batch:
            producer.send(topic, value=e)
        producer.flush()
        producer.close()
        print(f"\n[kafka]  停止，共发送 {count:,} 条")


# ---- CLI ----
def main():
    parser = argparse.ArgumentParser(description="电商用户行为日志生成器")
    sub = parser.add_subparsers(dest="mode", required=True)

    # batch 模式
    bp = sub.add_parser("batch", help="生成 CSV 文件")
    bp.add_argument("--count", type=int, default=10000, help="事件数量")
    bp.add_argument("--output", default="data/events.csv", help="输出路径")
    bp.add_argument("--users", type=int, default=100000, help="用户数")
    bp.add_argument("--seed", type=int, default=42)

    # kafka 模式
    kp = sub.add_parser("kafka", help="发送到 Kafka")
    kp.add_argument("--count", type=int, default=None, help="发送数量（省略则无限流式发送）")
    kp.add_argument("--rate", type=int, default=100, help="每秒发送速率")
    kp.add_argument("--bootstrap-server", default="localhost:9092")
    kp.add_argument("--topic", default="events")
    kp.add_argument("--users", type=int, default=100000)
    kp.add_argument("--seed", type=int, default=42)

    # console 模式
    cp = sub.add_parser("console", help="打印到控制台（调试用）")
    cp.add_argument("--count", type=int, default=10)
    cp.add_argument("--users", type=int, default=100000)
    cp.add_argument("--seed", type=int, default=42)

    args = parser.parse_args()
    gen = EventGenerator(total_users=args.users, seed=args.seed)

    if args.mode == "batch":
        events = gen.generate_batch(args.count)
        write_csv(events, args.output)

    elif args.mode == "kafka":
        if args.count:
            events = gen.generate_batch(args.count)
            send_to_kafka(events, args.bootstrap_server, args.topic)
        else:
            stream_to_kafka(gen, args.bootstrap_server, args.rate, args.topic)

    elif args.mode == "console":
        events = gen.generate_batch(args.count)
        for e in events:
            print(json.dumps(e, ensure_ascii=False))


if __name__ == "__main__":
    main()
