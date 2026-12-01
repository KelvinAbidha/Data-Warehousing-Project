"""
ICS 2315 - Data Architecture & Warehousing
Assignment 2: Graph Data Analytics with Neo4j
"""

import os
import pandas as pd
from neo4j import GraphDatabase
from dotenv import load_dotenv

load_dotenv()
URI      = os.getenv("NEO4J_URI", "bolt://localhost:7687")
USER     = os.getenv("NEO4J_USER", "neo4j")
PASSWORD = os.getenv("NEO4J_PASSWORD", "coursework2026")
EXCEL    = "data/TRAFFIC ACCIDENTS DATA CLEANED.xlsx"


# ── 1. DATA CLEANING & SEVERITY RATING ───────────────────────────────────────
def load_data():
    df = pd.read_excel(EXCEL)
    for col in ["accident_spot", "area", "county", "road_highway", "accident_cause", "victims", "risk_level"]:
        df[col] = df[col].astype(str).str.strip()

    df["county"] = df["county"].replace({"Nairobi ": "Nairobi", "Muranga": "Murang'a", "Uansin Gishi": "Uasin Gishu"})
    df["total_dead"]         = df["total_dead"].fillna(0).astype(int)
    df["accident_spot_freq"] = df["accident_spot_freq"].fillna(1).astype(int)
    df["road_highway_freq"]  = df["road_highway_freq"].fillna(1).astype(int)
    df["date"]               = pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d")
    df["accident_id"]        = [f"ACC_{i+1:03d}" for i in range(len(df))]

    # Rate severity based on fatalities, spot frequency, and risk weight
    weights = {"High": 3.0, "Medium": 2.0, "Low": 1.0}
    def rate(r):
        score = round((r.total_dead * 2.5) + r.accident_spot_freq + weights.get(r.risk_level, 1.0), 2)
        if r.total_dead >= 3 or r.risk_level == "High" or score >= 8.0: return "Severe", score
        if r.total_dead >= 1 or r.risk_level == "Medium" or score >= 4.0: return "Moderate", score
        return "Minor", score

    df["impact_level"], df["severity_score"] = zip(*[rate(r) for r in df.itertuples()])
    print(f"[ETL] Loaded {len(df)} incidents. Severity counts: {df['impact_level'].value_counts().to_dict()}")
    return df


# ── 2. BUILD PROPERTY GRAPH ──────────────────────────────────────────────────
def build_graph(driver, df):
    with driver.session() as session:
        session.run("MATCH (n) DETACH DELETE n")
        for label, prop in [("Accident", "id"), ("Traffic", "name"), ("Location", "name"), ("Cause", "name"), ("County", "name")]:
            session.run(f"CREATE CONSTRAINT IF NOT EXISTS FOR (n:{label}) REQUIRE n.{prop} IS UNIQUE")

        # Bulk-load nodes and rated relationships in one Cypher transaction
        session.run("""
        UNWIND $rows AS row
        MERGE (a:Accident {id: row.accident_id})
        SET a.date = date(row.date), a.total_dead = row.total_dead, a.severity_score = row.severity_score

        MERGE (t:Traffic  {name: row.road_highway})
        MERGE (l:Location {name: row.accident_spot}) SET l.area = row.area
        MERGE (c:Cause    {name: row.accident_cause})
        MERGE (co:County  {name: row.county})

        MERGE (a)-[r1:OCCURRED_ON]->(t)
        SET r1.severity = row.impact_level, r1.severity_score = row.severity_score, r1.fatalities = row.total_dead

        MERGE (a)-[:LOCATED_AT]->(l)
        MERGE (l)-[:PART_OF]->(t)
        MERGE (l)-[:IN_COUNTY]->(co)
        MERGE (a)-[:CAUSED_BY {fatalities: row.total_dead}]->(c)
        """, rows=df.to_dict(orient="records"))

        nodes = session.run("MATCH (n) RETURN count(n) AS c").single()["c"]
        rels  = session.run("MATCH ()-[r]->() RETURN count(r) AS c").single()["c"]
        print(f"[Graph] Created {nodes} nodes and {rels} relationships.")


# ── 3. CYPHER ANALYTICS ──────────────────────────────────────────────────────
def run_analytics(driver):
    with driver.session() as s:
        print("\n1. Top 5 Dangerous Highways:")
        for r in s.run("""
            MATCH (a:Accident)-[r:OCCURRED_ON]->(t:Traffic)
            RETURN t.name AS road, count(a) AS inc, sum(r.fatalities) AS dead,
                   count(CASE WHEN r.severity='Severe' THEN 1 END) AS severe
            ORDER BY dead DESC LIMIT 5"""):
            print(f"  {r['road']}: {r['dead']} deaths | {r['inc']} incidents ({r['severe']} Severe)")

        print("\n2. Multi-Hop Root Causes in Nakuru County:")
        for r in s.run("""
            MATCH (:County {name:'Nakuru'})<-[:IN_COUNTY]-(l:Location)<-[:LOCATED_AT]-(a:Accident)-[:CAUSED_BY]->(c:Cause)
            RETURN c.name AS cause, sum(a.total_dead) AS dead, collect(DISTINCT l.name) AS spots
            ORDER BY dead DESC LIMIT 3"""):
            print(f"  {r['cause']}: {r['dead']} deaths | Spots: {', '.join(r['spots'][:3])}")

        print("\n3. High-Degree Blackspot Centrality:")
        for r in s.run("""
            MATCH (l:Location)<-[:LOCATED_AT]-(a:Accident)-[r:OCCURRED_ON]->(t:Traffic)
            RETURN l.name AS spot, t.name AS road, count(a) AS inc, sum(r.fatalities) AS dead
            ORDER BY inc DESC, dead DESC LIMIT 5"""):
            print(f"  [{r['spot']}] on {r['road']} -> {r['inc']} incidents ({r['dead']} deaths)")

        print("\n4. Rated Severity Distribution:")
        for r in s.run("""
            MATCH ()-[r:OCCURRED_ON]->()
            RETURN r.severity AS sev, count(r) AS links, sum(r.fatalities) AS dead, round(avg(r.severity_score),2) AS avg
            ORDER BY dead DESC"""):
            print(f"  [{r['sev']}]: {r['links']} links | {r['dead']} deaths | Avg Score = {r['avg']}")


if __name__ == "__main__":
    driver = GraphDatabase.driver(URI, auth=(USER, PASSWORD))
    try:
        df = load_data()
        build_graph(driver, df)
        run_analytics(driver)
    finally:
        driver.close()
