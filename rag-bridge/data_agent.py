"""
大数据分析 Agent — 混合模式：实时数据 + 历史报告 RAG + LLM 综合分析

查询流程:
    1. 实时查询 (Redis / MySQL / Hive) → 当前数据
    2. 向量检索 (ChromaDB)           → 历史报告 + 趋势上下文
    3. LLM 综合分析                   → 数据 + 趋势 + 原因 + 建议
"""

import os
import warnings
warnings.filterwarnings("ignore")

from langchain_core.messages import HumanMessage, SystemMessage

from data_tools import query_redis_rankings, query_mysql_orders, query_hive_warehouse

# ============================================================
# LLM 工厂
# ============================================================
def _create_llm(temperature: float = 0.2):
    provider = os.getenv("RAG_LLM_PROVIDER", "deepseek").lower()
    model = os.getenv("RAG_LLM_MODEL", "deepseek-chat")
    base_url = os.getenv("RAG_LLM_BASE_URL", "https://api.deepseek.com")
    api_key = os.getenv("RAG_LLM_API_KEY", "")

    if provider == "ollama":
        from langchain_ollama import ChatOllama
        return ChatOllama(model=model, base_url=base_url, temperature=temperature)
    elif provider == "anthropic":
        from langchain_anthropic import ChatAnthropic
        return ChatAnthropic(model=model, api_key=api_key, temperature=temperature)
    else:
        from langchain_openai import ChatOpenAI
        return ChatOpenAI(model=model, base_url=base_url, api_key=api_key, temperature=temperature)


# ============================================================
# RAG 检索 — 历史报告
# ============================================================
CHROMA_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "chroma_reports")

# RAGE 缓存的中文 embedding 模型路径（离线使用）
_RAGE_EMBED_DIR = os.path.join(
    os.path.dirname(__file__), "..", "..", "RAGE", "my_models",
    "hub", "models--shibing624--text2vec-base-chinese", "snapshots",
    "183bb99aa7af74355fb58d16edf8c13ae7c5433e"
)

def _search_history(query: str, k: int = 4) -> str:
    """语义检索相似历史报告"""
    if not os.path.exists(CHROMA_DIR):
        return ""
    try:
        os.environ["HF_HUB_OFFLINE"] = "1"
        os.environ["TRANSFORMERS_OFFLINE"] = "1"
        from langchain_huggingface import HuggingFaceEmbeddings
        from langchain_chroma import Chroma

        emb_fn = HuggingFaceEmbeddings(
            model_name=_RAGE_EMBED_DIR if os.path.exists(_RAGE_EMBED_DIR)
                else "shibing624/text2vec-base-chinese",
            model_kwargs={"device": "cpu"},
        )
        store = Chroma(
            persist_directory=CHROMA_DIR,
            embedding_function=emb_fn,
            collection_name="data_reports",
        )
        results = store.similarity_search_with_score(query, k=k)
        if not results:
            return ""
        lines = ["[历史相关报告]"]
        for doc, score in results:
            lines.append(f"--- {doc.metadata.get('date', '?')} (相关度: {score:.3f}) ---")
            lines.append(doc.page_content[:600])
        return "\n\n".join(lines)
    except Exception as e:
        return f"（历史检索暂不可用: {e}）"


# ============================================================
# 实时数据
# ============================================================
def _query_live_data(question: str) -> str:
    """自动查询实时数据"""
    parts = []

    if any(kw in question for kw in ["排名", "排行", "最好", "最高", "最强", "热门"]):
        parts.append(query_redis_rankings("all"))

    mysql_kw = ["订单", "销售额", "总共", "多少", "最近", "今天", "昨天",
                "变化", "趋势", "为什么", "服装", "电子产品", "家居", "食品", "图书",
                "省份", "省", "地区", "分布", "统计"]
    if any(kw in question for kw in mysql_kw):
        if "省份" in question or "省" in question:
            parts.append(query_mysql_orders("province"))
        elif "趋势" in question or "变化" in question or "为什么" in question or "最近" in question or "日报" in question:
            parts.append(query_mysql_orders("daily"))
            parts.append(query_mysql_orders("summary"))
        elif any(c in question for c in ["服装", "电子产品", "家居", "食品", "图书"]):
            cat = next((c for c in ["服装", "电子产品", "家居", "食品", "图书"] if c in question), None)
            parts.append(query_mysql_orders("categories", category=cat))
        else:
            parts.append(query_mysql_orders("summary"))

    if not parts:
        parts.append(query_mysql_orders("summary"))
        parts.append(query_redis_rankings("all"))

    return "\n\n".join(parts)


# ============================================================
# 综合分析 Prompt
# ============================================================
SYSTEM_PROMPT = """你是一个资深电商数据分析师。你会收到：

1. **当前实时数据** — 来自数据平台 (Redis/MySQL)
2. **历史报告** — 过去日期的分析报告（可能为空）

请按以下结构回答：

### 📊 当前情况
- 用当前数据直接回答用户问题
- 数字加千分位（¥1,234,567）

### 📈 历史对比
- 如果提供了历史报告，计算环比变化
- 指出趋势方向（上升/下降/稳定）
- 如果历史报告为空，写"暂无历史数据做对比"

### 🔍 原因分析
- 基于数据变化给出可能原因
- 哪个品类/地区贡献了主要变化
- 如有异常波动，标注

### 💡 建议
- 1-2 条可执行的业务建议

规则：简洁专业，实事求是，不做无数据支撑的断言。"""


# ============================================================
# 主函数
# ============================================================
def query_data(question: str) -> dict:
    live = _query_live_data(question)
    history = _search_history(question)

    llm = _create_llm(temperature=0.2)
    context = f"## 当前实时数据\n{live}"
    if history:
        context += f"\n\n## 历史报告 (RAG检索)\n{history}"

    messages = [
        SystemMessage(content=SYSTEM_PROMPT),
        HumanMessage(content=f"用户问题: {question}\n\n{context}"),
    ]
    response = llm.invoke(messages)
    return {
        "question": question,
        "answer": response.content.strip() if hasattr(response, "content") else str(response),
        "has_history": bool(history),
    }


# ============================================================
# 意图检测
# ============================================================
DATA_KEYWORDS = [
    "订单", "销售", "卖", "排行", "排名", "品类", "省份", "销售额",
    "统计", "报表", "多少", "PV", "UV", "留存", "日报",
    "服装", "电子产品", "家居", "食品", "图书",
    "趋势", "变化", "为什么", "涨", "跌", "上升", "下降",
    "redis", "mysql", "hive", "数仓", "实时",
]


def is_data_query(text: str) -> bool:
    text_lower = text.lower()
    if any(kw in text_lower for kw in ["病", "症状", "治疗", "药物", "诊断", "手术", "医生"]):
        return False
    return any(kw in text_lower for kw in DATA_KEYWORDS)
