#!/usr/bin/env python3
"""
历史报告向量索引器 — 读取 reports_history/*.txt → 切块 → Embed → ChromaDB

用法:
    python3 report_indexer.py              # 增量索引新报告
    python3 report_indexer.py --rebuild    # 重建全部索引
"""

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from langchain_core.documents import Document
from langchain_text_splitters import RecursiveCharacterTextSplitter

# ── 配置 ──
REPORT_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "reports_history")
CHROMA_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "chroma_reports")

# 用 RAGE 同款 embedding（shibing624/text2vec-base-chinese），从 HuggingFace 加载
# 如果没有网络，降级用 Chroma 内置的 sentence-transformers


def get_embeddings():
    """获取 embedding 模型 — 用 RAGE 缓存的中文模型 (离线)"""
    # 使用 RAGE 已下载的模型缓存
    RAGE_MODELS = os.path.join(
        os.path.dirname(__file__), "..", "..", "RAGE", "my_models",
        "hub", "models--shibing624--text2vec-base-chinese", "snapshots",
        "183bb99aa7af74355fb58d16edf8c13ae7c5433e"
    )
    # 强制离线，使用缓存模型
    os.environ["HF_HUB_OFFLINE"] = "1"
    os.environ["TRANSFORMERS_OFFLINE"] = "1"

    from langchain_huggingface import HuggingFaceEmbeddings
    return HuggingFaceEmbeddings(
        model_name=RAGE_MODELS,
        model_kwargs={"device": "cpu"},
    )


def index_reports(rebuild: bool = False):
    """索引所有报告到 ChromaDB"""
    from chromadb import PersistentClient
    from langchain_chroma import Chroma

    if not os.path.exists(REPORT_DIR):
        print(f"报告目录不存在: {REPORT_DIR}")
        return

    files = sorted([f for f in os.listdir(REPORT_DIR) if f.endswith(".txt")])
    if not files:
        print("没有报告文件需要索引")
        return

    print(f"找到 {len(files)} 份报告")

    # 加载文档
    docs = []
    for fname in files:
        path = os.path.join(REPORT_DIR, fname)
        with open(path) as f:
            text = f.read()
        date_str = fname.replace("daily_report_", "").replace(".txt", "")
        docs.append(Document(page_content=text, metadata={"date": date_str, "source": fname}))

    # 切块
    splitter = RecursiveCharacterTextSplitter(
        chunk_size=800, chunk_overlap=100,
        separators=["\n\n", "\n", "。", "；", "，"],
    )
    chunks = splitter.split_documents(docs)
    print(f"切分为 {len(chunks)} 个文本块")

    # 获取 embeddings
    embeddings = get_embeddings()

    if rebuild and os.path.exists(CHROMA_DIR):
        import shutil
        shutil.rmtree(CHROMA_DIR)
        print("已清理旧索引")

    # 存入 ChromaDB
    vectorstore = Chroma.from_documents(
        documents=chunks,
        embedding=embeddings,
        persist_directory=CHROMA_DIR,
        collection_name="data_reports",
    )
    print(f"✅ 索引完成: {len(chunks)} 块 → {CHROMA_DIR}")
    return vectorstore


def search_reports(query: str, k: int = 3) -> list[Document]:
    """语义检索历史报告"""
    from langchain_chroma import Chroma

    embeddings = get_embeddings()
    vectorstore = Chroma(
        persist_directory=CHROMA_DIR,
        embedding_function=embeddings,
        collection_name="data_reports",
    )
    results = vectorstore.similarity_search_with_score(query, k=k)
    return [(doc, score) for doc, score in results]


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rebuild", action="store_true")
    parser.add_argument("--search", help="测试检索")
    args = parser.parse_args()

    if args.search:
        results = search_reports(args.search)
        for doc, score in results:
            print(f"[{doc.metadata['date']}] score={score:.3f}")
            print(doc.page_content[:300])
            print("---")
    else:
        index_reports(rebuild=args.rebuild)
