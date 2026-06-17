#!/usr/bin/env python3
"""
AI 数据分析微服务 — 独立 FastAPI 端点

启动:
    python3 rag-bridge/api.py
    访问: http://localhost:8001/docs

LLM 配置 (环境变量，与 RAGE 系统共用):
    RAG_LLM_PROVIDER  — ollama | deepseek | openai
    RAG_LLM_MODEL     — qwen3.5:4b | deepseek-chat | gpt-4
    RAG_LLM_BASE_URL  — http://localhost:11434 | https://api.deepseek.com
    RAG_LLM_API_KEY   — API Key（云端需要）
"""

import time
import sys
import os

# 确保能找到同目录的模块
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

app = FastAPI(title="AI Data Analyst", version="1.0")


class QueryRequest(BaseModel):
    question: str = Field(..., min_length=1, description="自然语言数据问题，如'服装品类卖了多少？'")


class QueryResponse(BaseModel):
    question: str
    answer: str
    data_context: str = ""
    elapsed_seconds: float


class HealthResponse(BaseModel):
    status: str
    llm_provider: str
    llm_model: str
    data_sources: dict


@app.get("/health", response_model=HealthResponse)
def health():
    """健康检查"""
    import socket
    sources = {}
    for name, port in [("Redis", 6379), ("MySQL", 3306), ("Hive", 10000)]:
        s = socket.socket(); s.settimeout(1)
        try:
            s.connect(("localhost", port)); s.close()
            sources[name] = "connected"
        except:
            sources[name] = "unreachable"
    return HealthResponse(
        status="ready",
        llm_provider=os.getenv("RAG_LLM_PROVIDER", "deepseek"),
        llm_model=os.getenv("RAG_LLM_MODEL", "deepseek-chat"),
        data_sources=sources,
    )


@app.post("/query", response_model=QueryResponse)
def query_data_endpoint(req: QueryRequest):
    """用自然语言查询大数据平台"""
    from data_agent import query_data

    t0 = time.time()
    result = query_data(req.question)
    return QueryResponse(
        question=req.question,
        answer=result["answer"],
        data_context=result.get("data_context", ""),
        elapsed_seconds=round(time.time() - t0, 2),
    )


if __name__ == "__main__":
    import uvicorn
    print("AI Data Analyst → http://localhost:8001")
    print("API Docs         → http://localhost:8001/docs")
    uvicorn.run(app, host="0.0.0.0", port=8001, log_level="info")
