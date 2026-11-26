"""
ICS 2315 - Data Architecture & Warehousing
MongoDB: Document Store, Indexing Experiment & Aggregation Pipelines
"""

import os
from datetime import datetime
import pandas as pd
import pymongo
from dotenv import load_dotenv

load_dotenv()
URI  = os.getenv("MONGO_URI", "mongodb://localhost:27017/")
DB   = os.getenv("MONGO_DB_NAME", "coursework_nse")
CSV  = "data/cleaned_nse_stocks_2007_2012.csv"


def get_collection():
    client = pymongo.MongoClient(URI)
    return client, client[DB]["stocks"]


# ── 1. INGEST ────────────────────────────────────────────────────────────────
def ingest():
    df = pd.read_csv(CSV, parse_dates=["date"])
    client, col = get_collection()
    col.drop()

    docs = [
        {
            "code": r.code, "name": r.name,
            "date": r.date.to_pydatetime(), "source_year": int(r.source_year),
            "trading":      {"day_price": r.day_price, "volume": int(r.volume),
                             "change_pct": r.change_pct, "adjust": r.adjust},
            "intraday":     {"low": r.day_low,          "high": r.day_high},
            "yearly_range": {"low": r.twelve_month_low, "high": r.twelve_month_high},
        }
        for r in df.itertuples(index=False)
    ]

    col.insert_many(docs, ordered=False)
    print(f"[Mongo] Ingested {col.count_documents({}):,} documents.")
    client.close()


# ── 2. INDEXING EXPERIMENT ───────────────────────────────────────────────────
def indexing_experiment():
    client, col = get_collection()

    query  = {"code": "SCOM",
               "date": {"$gte": datetime(2012,1,1), "$lte": datetime(2012,12,31)},
               "trading.volume": {"$gt": 1_000_000}}
    sort   = [("date", pymongo.DESCENDING)]

    def stats(exp):
        s = exp["executionStats"]
        st = s["executionStages"]
        stage = f"{st['stage']} -> {st.get('inputStage',{}).get('stage','')}"
        return stage, s["totalDocsExamined"], s["executionTimeMillis"]

    # Phase 1 — no index (COLLSCAN)
    col.drop_indexes()
    s1 = stats(col.find(query).sort(sort).explain())
    print(f"[No Index]       stage={s1[0]}  docs={s1[1]}  time={s1[2]}ms")

    # Phase 2 — single field index on code
    col.create_index([("code", pymongo.ASCENDING)])
    s2 = stats(col.find(query).sort(sort).explain())
    print(f"[Single Index]   stage={s2[0]}  docs={s2[1]}  time={s2[2]}ms")

    # Phase 3 — compound index (ESR Rule: Equality → Sort → Range)
    col.create_index([("code", pymongo.ASCENDING), ("date", pymongo.DESCENDING)])
    s3 = stats(col.find(query).sort(sort).explain())
    print(f"[Compound Index] stage={s3[0]}  docs={s3[1]}  time={s3[2]}ms")

    client.close()


# ── 3. AGGREGATION PIPELINES (MapReduce equivalent) ──────────────────────────
def aggregations():
    client, col = get_collection()

    # Top 5 stocks by total volume traded
    top_volume = col.aggregate([
        {"$group": {"_id": "$code", "name": {"$first": "$name"},
                    "total_volume": {"$sum": "$trading.volume"},
                    "avg_price":    {"$avg": "$trading.day_price"}}},
        {"$sort":  {"total_volume": -1}},
        {"$limit": 5},
    ])
    print("\nTop 5 Stocks by Volume (2007-2012):")
    for r in top_volume:
        print(f"  {r['_id']} | {r['name']} | Vol={r['total_volume']:,} | Avg=KES {r['avg_price']:.2f}")

    # Annual market volume growth
    annual = col.aggregate([
        {"$group": {"_id": "$source_year",
                    "market_volume": {"$sum": "$trading.volume"}}},
        {"$sort": {"_id": 1}},
    ])
    print("\nAnnual Market Volume:")
    for r in annual:
        print(f"  {r['_id']}: {r['market_volume']:,} shares")

    client.close()


if __name__ == "__main__":
    ingest()
    indexing_experiment()
    aggregations()
