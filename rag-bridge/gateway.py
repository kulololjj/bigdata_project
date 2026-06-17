#!/usr/bin/env python3
"""
统一 AI 网关 — RAGE(医疗) + BigData(分析) 自动路由

启动:
    python3 rag-bridge/gateway.py
    端口: 8002

逻辑:
    检测到数据问题 → 转给 :8001 (Data Bridge)
    检测到医疗问题 → 转给 :8000 (RAGE)
    都能回答 → 两边都问，合并结果
"""

import sys
import os
import json
import time
import requests

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from fastapi import FastAPI
from pydantic import BaseModel, Field
from data_agent import is_data_query

RAGE_URL = "http://localhost:8000"
DATA_URL = "http://localhost:8001"

app = FastAPI(title="AI Gateway — RAGE + BigData", version="1.0")


class GatewayRequest(BaseModel):
    question: str = Field(..., min_length=1)
    mode: str = Field("auto", description="auto | medical | data | both")


class GatewayResponse(BaseModel):
    question: str
    mode: str
    medical_answer: str = ""
    data_answer: str = ""
    combined_answer: str


@app.post("/ask", response_model=GatewayResponse)
def ask(req: GatewayRequest):
    is_data = is_data_query(req.question)
    medical_answer = ""
    data_answer = ""

    # ── 路由决策 ──
    call_medical = req.mode in ("auto", "medical", "both")
    call_data = req.mode in ("auto", "data", "both")

    if req.mode == "auto":
        # 自动模式：数据问题优先走 Data Bridge
        if is_data:
            call_medical = False
        # 含医疗关键词就走 RAGE
        medical_kw = ["病", "症状", "治疗", "药物", "药", "诊断", "检查", "手术", "医生", "患者", "医院"]
        if any(kw in req.question for kw in medical_kw):
            call_data = req.mode == "both"

    # ── 调用 RAGE ──
    if call_medical:
        try:
            resp = requests.post(f"{RAGE_URL}/query",
                json={"question": req.question, "history": []}, timeout=120)
            if resp.status_code == 200:
                medical_answer = resp.json().get("answer", "")
        except Exception as e:
            medical_answer = f"（RAGE 未响应: {e}）"

    # ── 调用 Data Bridge ──
    if call_data:
        try:
            resp = requests.post(f"{DATA_URL}/query",
                json={"question": req.question}, timeout=30)
            if resp.status_code == 200:
                data_answer = resp.json().get("answer", "")
        except Exception as e:
            data_answer = f"（Data Bridge 未响应: {e}）"

    # ── 合并 ──
    if medical_answer and data_answer:
        combined = f"📊 **数据分析**\n{data_answer}\n\n🏥 **医疗知识**\n{medical_answer}"
    elif data_answer:
        combined = data_answer
    elif medical_answer:
        combined = medical_answer
    else:
        combined = "两边服务都未响应。请确认 RAGE(:8000) 和 Data Bridge(:8001) 正在运行。"

    return GatewayResponse(
        question=req.question,
        mode=req.mode,
        medical_answer=medical_answer,
        data_answer=data_answer,
        combined_answer=combined,
    )


@app.get("/health")
def health():
    rage_ok = data_ok = False
    try:
        requests.get(f"{RAGE_URL}/health", timeout=2); rage_ok = True
    except: pass
    try:
        requests.get(f"{DATA_URL}/health", timeout=2); data_ok = True
    except: pass
    return {
        "gateway": "running",
        "rage": "online" if rage_ok else "offline",
        "data_bridge": "online" if data_ok else "offline",
        "endpoints": {
            "ask": "POST /ask",
            "health": "GET /health",
        }
    }


@app.get("/")
def root():
    return {
        "service": "AI Gateway — RAGE + BigData",
        "usage": "POST /ask {\"question\": \"...\", \"mode\": \"auto|medical|data|both\"}",
        "example": 'curl -X POST http://localhost:8002/ask -d \'{"question": "电子产品卖了多少？"}\'',
    }


if __name__ == "__main__":
    import uvicorn
    print("AI Gateway → http://localhost:8002")
    print("  POST /ask  — 自动路由到 RAGE + Data Bridge")
    print("  GET  /health")
    uvicorn.run(app, host="0.0.0.0", port=8002, log_level="info")
