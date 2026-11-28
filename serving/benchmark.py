"""Compare representative queries before and after indexing, on the same data and conditions.

The real ``complaints`` collection is never modified. The script copies it to a temporary
collection, runs each query with no secondary indexes, creates the serving indexes on the copy,
runs the same queries again, records MongoDB's executionStats, and drops the copy.

Run:  python -m serving.benchmark --repeat 5
Outputs: data/serving/index_benchmark.json and data/serving/index_benchmark.md
"""
import argparse
import json
import statistics
import sys
import time
from datetime import datetime
from pathlib import Path

from serving.config import COMPLAINTS, get_db
from serving.indexes import ensure_complaint_indexes
from serving.queries import build_match, top_companies_with_referral_delay

BENCH = "bench_complaints"


def _busiest(db, field):
    top = list(db[COMPLAINTS].aggregate([
        {"$group": {"_id": f"${field}", "n": {"$sum": 1}}}, {"$sort": {"n": -1}}, {"$limit": 1}]))
    return top[0]["_id"] if top else None


def _latest_year_window(db):
    latest = db[COMPLAINTS].find_one({}, {"year_month": 1}, sort=[("date_received", -1)])
    if not latest:
        return None, None
    year, month = latest["year_month"].split("-")
    return f"{int(year) - 1}-{month}", latest["year_month"]


def representative_queries(db):
    """Dashboard-style queries with conditions taken from the loaded data."""
    date_from, date_to = _latest_year_window(db)
    state = _busiest(db, "state")
    issue = _busiest(db, "issue")
    return [
        {"name": "Federal complaints in the last 12 months (count)",
         "pipeline": [build_match("date_received", date_from, date_to, loan_types=["Federal"]),
                      {"$count": "complaints"}]},
        {"name": f"Complaints in state {state}, last 12 months, by month",
         "pipeline": [build_match("date_received", date_from, date_to, states=[state]),
                      {"$group": {"_id": "$year_month", "complaints": {"$sum": 1}}}, {"$sort": {"_id": 1}}]},
        {"name": f"Issue '{issue}', last 12 months, by loan type",
         "pipeline": [build_match("date_received", date_from, date_to, issues=[issue]),
                      {"$group": {"_id": "$loan_type", "complaints": {"$sum": 1}}}, {"$sort": {"_id": 1}}]},
        {"name": "Top companies with median referral delay, last 12 months (Q6)",
         "pipeline": top_companies_with_referral_delay(date_from=date_from, date_to=date_to)},
    ]


def _find_key(node, key):
    if isinstance(node, dict):
        if key in node:
            yield node[key]
        for value in node.values():
            yield from _find_key(value, key)
    elif isinstance(node, list):
        for value in node:
            yield from _find_key(value, key)


def explain(db, collection, pipeline):
    plan = db.command({"explain": {"aggregate": collection, "pipeline": pipeline, "cursor": {}},
                       "verbosity": "executionStats"})
    stats = next(_find_key(plan, "executionStats"), {})
    winning = next(_find_key(plan, "winningPlan"), {})
    stages = sorted(set(_find_key(winning, "stage")))
    index_names = sorted(set(_find_key(winning, "indexName")))
    return {
        "execution_time_ms": stats.get("executionTimeMillis"),
        "docs_examined": stats.get("totalDocsExamined"),
        "keys_examined": stats.get("totalKeysExamined"),
        "plan_stages": stages,
        "indexes_used": index_names,
        # COUNT_SCAN is an index-only count: MongoDB answers from the index without reading documents.
        "scan": ("COLLSCAN" if "COLLSCAN" in stages else "IXSCAN" if "IXSCAN" in stages
                 else "COUNT_SCAN (index only)" if "COUNT_SCAN" in stages else "other"),
    }


def measure(db, collection, pipeline, repeat):
    timings = []
    result = None
    for _ in range(repeat):
        start = time.perf_counter()
        result = list(db[collection].aggregate(pipeline, allowDiskUse=True))
        timings.append((time.perf_counter() - start) * 1000)
    row = explain(db, collection, pipeline)
    row["median_wall_ms"] = round(statistics.median(timings), 2)
    row["result_rows"] = len(result)
    row["result_preview"] = result[:3]
    return row


def run(db, repeat=5):
    if db[COMPLAINTS].estimated_document_count() == 0:
        raise RuntimeError("The complaints collection is empty; run python -m serving.load first")
    db[BENCH].drop()
    list(db[COMPLAINTS].aggregate([{"$match": {}}, {"$out": BENCH}], allowDiskUse=True))
    try:
        queries = representative_queries(db)
        results = []
        for query in queries:
            results.append({"query": query["name"], "before": measure(db, BENCH, query["pipeline"], repeat)})
        ensure_complaint_indexes(db, BENCH, include_unique=False)
        for row, query in zip(results, queries):
            row["after"] = measure(db, BENCH, query["pipeline"], repeat)
            row["same_result"] = row["before"]["result_preview"] == row["after"]["result_preview"]
        return {"documents": db[BENCH].estimated_document_count(), "repeat": repeat, "queries": results}
    finally:
        db[BENCH].drop()


def to_markdown(report):
    lines = [
        f"# Index benchmark ({report['documents']:,} complaint documents, median of {report['repeat']} runs)",
        "",
        "| Query | Plan before | Docs examined before | Median ms before | Plan after (index) "
        "| Keys examined after | Docs examined after | Median ms after | Same result |",
        "|---|---|---:|---:|---|---:|---:|---:|---|",
    ]
    for row in report["queries"]:
        b, a = row["before"], row["after"]
        lines.append(
            f"| {row['query']} | {b['scan']} | {b['docs_examined']} | {b['median_wall_ms']} | "
            f"{a['scan']} ({', '.join(a['indexes_used']) or '-'}) | {a['keys_examined']} | "
            f"{a['docs_examined']} | {a['median_wall_ms']} | {row['same_result']} |"
        )
    return "\n".join(lines) + "\n"


def _json_default(value):
    return value.isoformat() if isinstance(value, datetime) else str(value)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db")
    parser.add_argument("--repeat", type=int, default=5)
    parser.add_argument("--output-dir", default="data/serving")
    args = parser.parse_args(argv)
    report = run(get_db(args.db), args.repeat)
    out = Path(args.output_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / "index_benchmark.json").write_text(json.dumps(report, indent=2, default=_json_default) + "\n",
                                              encoding="utf-8")
    markdown = to_markdown(report)
    (out / "index_benchmark.md").write_text(markdown, encoding="utf-8")
    print(markdown)
    print(f"Saved {out / 'index_benchmark.md'} and {out / 'index_benchmark.json'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
