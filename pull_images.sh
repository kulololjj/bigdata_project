#!/bin/bash
# Docker 镜像批量拉取 + 重试脚本
# 用法: bash pull_images.sh

set -e

IMAGES=(
    "postgres:15"
    "apache/hadoop:3"
    "bitnami/spark:3.5"
    "confluentinc/cp-kafka:7.6.0"
    "apache/hive:4.0.0"
    "apache/airflow:2.10.0-python3.11"
)

TOTAL=${#IMAGES[@]}
SUCCESS=0
FAILED=()

echo "============================================"
echo "  Pulling $TOTAL Docker images"
echo "============================================"

for i in "${!IMAGES[@]}"; do
    img="${IMAGES[$i]}"
    echo ""
    echo "[$((i+1))/$TOTAL] Pulling $img ..."

    RETRY=0
    while [ $RETRY -lt 3 ]; do
        if timeout 120 docker pull "$img" 2>&1 | tail -3; then
            echo "  ✅ $img done"
            ((SUCCESS++))
            break
        else
            ((RETRY++))
            if [ $RETRY -lt 3 ]; then
                WAIT=$((RETRY * 30))
                echo "  ⏳ Retry $RETRY/3 in ${WAIT}s..."
                sleep $WAIT
            else
                echo "  ❌ $img FAILED after 3 retries"
                FAILED+=("$img")
            fi
        fi
    done

    # 成功后等 10 秒再拉下一个，避免限流
    sleep 10
done

echo ""
echo "============================================"
echo "  Results: $SUCCESS/$TOTAL succeeded"
echo "============================================"

if [ ${#FAILED[@]} -gt 0 ]; then
    echo "Failed images:"
    for f in "${FAILED[@]}"; do
        echo "  - $f"
    done
    echo ""
    echo "Run: docker login"
    echo "Then re-run: bash pull_images.sh"
    exit 1
else
    echo "All images pulled! Run: make start"
fi
