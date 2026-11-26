"""
ICS 2315 - Data Architecture & Warehousing
Cassandra: Query-Driven Modeling, Distributed Ingestion & Scan Rejection Experiment
"""

import os
import time
import pandas as pd
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args
from cassandra import InvalidRequest
from dotenv import load_dotenv

load_dotenv()
HOST     = os.getenv("CASSANDRA_HOST", "127.0.0.1")
PORT     = int(os.getenv("CASSANDRA_PORT", 9042))
KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "coursework_nse")
CSV      = "data/cleaned_nse_stocks_2007_2012.csv"


def connect():
    cluster = Cluster([HOST], port=PORT)
    session = cluster.connect()
    return cluster, session


# ── 1. SCHEMA ────────────────────────────────────────────────────────────────
def setup_schema(session):
    session.execute(f"""
        CREATE KEYSPACE IF NOT EXISTS {KEYSPACE}
        WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 1}};
    """)
    session.set_keyspace(KEYSPACE)

    # Table 1 — query: "give me all history for ticker X"
    # Partition key: code  → all rows for one ticker live on one node
    # Clustering:    date DESC → physically sorted on disk, range scans are free
    session.execute("""
        CREATE TABLE IF NOT EXISTS stock_history_by_ticker (
            code text, date date, name text,
            day_price double, previous_price double,
            day_low double, day_high double,
            volume bigint, change double, change_pct double,
            PRIMARY KEY ((code), date)
        ) WITH CLUSTERING ORDER BY (date DESC);
    """)

    # Table 2 — query: "give me the whole market for month Y"
    # Partition key: (year, month) → one month's data per node
    session.execute("""
        CREATE TABLE IF NOT EXISTS daily_market_snapshot (
            year int, month int, date date, code text, name text,
            day_price double, volume bigint, change_pct double,
            PRIMARY KEY ((year, month), date, code)
        ) WITH CLUSTERING ORDER BY (date DESC, code ASC);
    """)
    print("[Schema] Keyspace and tables ready.")


# ── 2. INGEST ────────────────────────────────────────────────────────────────
def ingest(session):
    df = pd.read_csv(CSV, parse_dates=["date"])

    s1 = session.prepare("""
        INSERT INTO stock_history_by_ticker
        (code, date, name, day_price, previous_price, day_low, day_high, volume, change, change_pct)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """)
    s2 = session.prepare("""
        INSERT INTO daily_market_snapshot
        (year, month, date, code, name, day_price, volume, change_pct)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    """)

    def safe(v): return None if pd.isna(v) else float(v)

    p1 = [(r.code, r.date.date(), r.name, safe(r.day_price), safe(r.previous_price),
           safe(r.day_low), safe(r.day_high), int(r.volume), safe(r.change), safe(r.change_pct))
          for r in df.itertuples(index=False)]

    p2 = [(r.date.year, r.date.month, r.date.date(), r.code, r.name,
           safe(r.day_price), int(r.volume), safe(r.change_pct))
          for r in df.itertuples(index=False)]

    t0 = time.time()
    execute_concurrent_with_args(session, s1, p1, concurrency=50)
    execute_concurrent_with_args(session, s2, p2, concurrency=50)
    print(f"[Ingest] {len(df):,} records loaded into both tables in {time.time()-t0:.2f}s.")


# ── 3. QUERY DEMONSTRATIONS ──────────────────────────────────────────────────
def run_queries(session):
    # Point lookup — single partition, direct node seek
    t0 = time.time()
    rows = list(session.execute("SELECT code, date, day_price, volume FROM stock_history_by_ticker WHERE code='SCOM' LIMIT 5;"))
    print(f"\n[Point Lookup] SCOM latest 5 rows — {(time.time()-t0)*1000:.2f} ms")
    for r in rows: print(f"  {r.date} | KES {r.day_price} | Vol {r.volume:,}")

    # Range scan — same partition, contiguous SSTable read
    t0 = time.time()
    rows = list(session.execute("SELECT code, date, day_price FROM stock_history_by_ticker WHERE code='EQTY' AND date>='2012-10-01' AND date<='2012-10-15';"))
    print(f"\n[Range Scan] EQTY Oct 2012 — {(time.time()-t0)*1000:.2f} ms ({len(rows)} rows)")


# ── 4. SCAN REJECTION EXPERIMENT ─────────────────────────────────────────────
def scan_experiment(session):
    print("\n[Experiment] Query without partition key:")
    try:
        session.execute("SELECT * FROM stock_history_by_ticker WHERE day_price > 100;")
    except InvalidRequest as e:
        print(f"  BLOCKED: {e}")

    t0 = time.time()
    session.execute("SELECT code, date, day_price FROM stock_history_by_ticker WHERE day_price > 100 LIMIT 3 ALLOW FILTERING;")
    print(f"  ALLOW FILTERING override — {(time.time()-t0)*1000:.2f} ms (cluster-wide broadcast)")


if __name__ == "__main__":
    cluster, session = connect()
    try:
        setup_schema(session)
        ingest(session)
        run_queries(session)
        scan_experiment(session)
    finally:
        cluster.shutdown()
