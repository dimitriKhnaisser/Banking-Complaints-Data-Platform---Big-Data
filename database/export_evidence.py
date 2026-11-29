"""Export Part 3 evidence for the report and the repository (brief section 11: data artefacts).

Reads the serving database and Part 3's local run outputs, and writes a self-contained folder:

    docs/evidence/part3/
      README.md                          index and reconciliation summary
      01_collections_indexes.json        collections, document counts, indexes, schema validator
      02_data_dictionary.md              complaint document fields, BSON types and examples
      03_issue_group_mapping.md          issue label -> issue_group mapping with complaint counts
      04_sample_documents.json           sample curated complaints, aggregate documents, latest load run
      05_load_history.json               every load run: source, counts, checks, refresh time
      06_query_examples.md               every query: purpose, collection, pipeline, first result rows
      07_query_results.json              full results of every query (default comparison window)
      08_index_benchmark.md / .json      before/after index measurement (copied from the last benchmark run)

Run after a successful load (and after ``python -m database.benchmark``):
    python -m database.export_evidence
"""
import argparse
import json
import shutil
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from bson import json_util

from database.aggregates import stats_total
from database.config import COMPLAINTS, LOAD_RUNS, STATS, get_db
from database.queries import COMPARISON_START, QUERIES, freshness, pipeline_for, run_query
from database.schema import ISSUE_GROUPS, issue_group

DEFAULT_OUTPUT = "docs/evidence/part3"
DEFAULT_RUN_DIR = "data/database"


def _default(value):
    if isinstance(value, datetime):
        return value.isoformat()
    return str(value)


def _write_json(path, data):
    path.write_text(json.dumps(data, indent=2, default=_default, ensure_ascii=False) + "\n", encoding="utf-8")


def _bson_type(value):
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    if isinstance(value, float):
        return "double"
    if isinstance(value, datetime):
        return "date"
    if isinstance(value, dict):
        return "object"
    if isinstance(value, list):
        return "array"
    return "string"


def collections_and_indexes(db):
    result = {}
    options = {c["name"]: c.get("options", {}) for c in db.list_collections()}
    for name in (COMPLAINTS, STATS, LOAD_RUNS):
        indexes = [{"name": spec["name"], "keys": dict(spec["key"]), "unique": bool(spec.get("unique", False))}
                   for spec in db[name].list_indexes()]
        result[name] = {
            "documents": db[name].count_documents({}),
            "indexes": indexes,
            "validator": options.get(name, {}).get("validator"),
            "validation_level": options.get(name, {}).get("validationLevel"),
        }
    return result


def data_dictionary(db, sample_size=2000):
    """Field, observed BSON types and an example value, from a sample of complaint documents."""
    types, examples, present = {}, {}, Counter()
    sample = list(db[COMPLAINTS].aggregate([{"$sample": {"size": sample_size}}]))

    def walk(doc, prefix=""):
        for key, value in doc.items():
            name = f"{prefix}{key}"
            if isinstance(value, dict):
                walk(value, name + ".")
                continue
            types.setdefault(name, Counter())[_bson_type(value)] += 1
            if value is not None:
                present[name] += 1
                examples.setdefault(name, value)

    for doc in sample:
        walk(doc)
    lines = [
        "# Complaint document data dictionary (`complaints` collection)",
        "",
        f"Observed on a random sample of {len(sample):,} documents. \"Present\" is the share of the "
        "sample where the field has a value. Field meanings are documented in `database/README.md`.",
        "",
        "| Field | BSON type(s) | Present | Example |",
        "|---|---|---:|---|",
    ]
    for name in types:
        observed = ", ".join(t for t, _ in types[name].most_common())
        example = examples.get(name, "")
        example = example.isoformat() if isinstance(example, datetime) else str(example)
        example = example.replace("|", "/")[:60]
        share = present[name] / len(sample) if sample else 0
        lines.append(f"| `{name}` | {observed} | {share:.1%} | {example} |")
    return "\n".join(lines) + "\n"


def issue_group_mapping(db):
    counts = {row["_id"]: row["n"] for row in db[COMPLAINTS].aggregate(
        [{"$group": {"_id": "$issue", "n": {"$sum": 1}}}])}
    lines = [
        "# Issue label to `issue_group` mapping",
        "",
        "Team decision: CFPB renamed several student-loan issue labels over time, so the serving layer adds "
        "`issue_group` and keeps the original `issue`. Counts are all complaints in MongoDB (full history).",
        "",
        "| CFPB issue label | issue_group | Complaints | In mapping |",
        "|---|---|---:|---|",
    ]
    for label, n in sorted(counts.items(), key=lambda item: (issue_group(item[0]), -item[1])):
        known = (label or "").lower().replace("’", "'") in ISSUE_GROUPS
        lines.append(f"| {label} | {issue_group(label)} | {n:,} | {'yes' if known else 'NO (counted as Other)'} |")
    totals = Counter()
    for label, n in counts.items():
        totals[issue_group(label)] += n
    lines += ["", "| issue_group | Complaints |", "|---|---:|"]
    lines += [f"| {group} | {n:,} |" for group, n in totals.most_common()]
    lines.append(f"| **Total** | **{sum(totals.values()):,}** |")
    return "\n".join(lines) + "\n"


def sample_documents(db):
    historical = db[COMPLAINTS].find_one({"lineage.source_type": "historical"}, sort=[("date_received", -1)])
    api = db[COMPLAINTS].find_one({"lineage.source_type": "incremental_api"}, sort=[("date_received", -1)])
    stats = list(db[STATS].find({}, {"_id": 0}).sort([("month_start", -1), ("complaint_count", -1)]).limit(3))
    last_run = db[LOAD_RUNS].find_one({}, sort=[("finished_at", -1)])
    return {"complaint_from_historical_file": historical, "complaint_from_api": api,
            "aggregate_documents": stats, "latest_load_run": last_run}


def load_history(db):
    return list(db[LOAD_RUNS].find({}, {"_id": 0, "run_id": 1, "started_at": 1, "finished_at": 1, "source": 1,
                                         "quality_status": 1, "counts": 1, "checks": 1, "status": 1,
                                         "pruning": 1}).sort("finished_at", 1))


def _table(rows, limit=5):
    rows = rows[:limit]
    if not rows:
        return "_No rows._\n"
    columns = list(rows[0])
    out = ["| " + " | ".join(columns) + " |", "|" + "---|" * len(columns)]
    for row in rows:
        out.append("| " + " | ".join(_default(row.get(c)) if isinstance(row.get(c), datetime)
                                     else str(row.get(c)) for c in columns) + " |")
    return "\n".join(out) + "\n"


def query_examples(db):
    results, lines = {}, [
        "# Aggregation query examples",
        "",
        f"Default comparison window: from {COMPARISON_START} (team decision). Each query lists the collection it "
        "reads, the exact MongoDB pipeline and the first result rows. Full results: `07_query_results.json`.",
        "",
    ]
    for name, (builder, _) in QUERIES.items():
        collection, pipeline, filters = pipeline_for(name)
        rows = run_query(db, name)
        results[name] = rows
        purpose = (builder.__doc__ or "").strip().split("\n")[0]
        lines += [f"## {name}", "", purpose, "",
                  f"Collection: `{collection}` · Filters: `{json.dumps(filters)}` · Rows: {len(rows)}", "",
                  "```json", json_util.dumps(pipeline, indent=2, json_options=json_util.RELAXED_JSON_OPTIONS), "```",
                  "", _table(rows), ""]
    return "\n".join(lines), results


def export(db, output=DEFAULT_OUTPUT, run_dir=DEFAULT_RUN_DIR):
    out = Path(output)
    out.mkdir(parents=True, exist_ok=True)
    generated = datetime.now(timezone.utc)

    collections = collections_and_indexes(db)
    _write_json(out / "01_collections_indexes.json", collections)
    (out / "02_data_dictionary.md").write_text(data_dictionary(db), encoding="utf-8")
    (out / "03_issue_group_mapping.md").write_text(issue_group_mapping(db), encoding="utf-8")
    _write_json(out / "04_sample_documents.json", sample_documents(db))
    history = load_history(db)
    _write_json(out / "05_load_history.json", history)
    examples, results = query_examples(db)
    (out / "06_query_examples.md").write_text(examples, encoding="utf-8")
    _write_json(out / "07_query_results.json", {"generated_at_utc": generated, "freshness": freshness(db),
                                                **results})
    copied = []
    for name in ("index_benchmark.md", "index_benchmark.json"):
        source = Path(run_dir) / name
        if source.exists():
            shutil.copyfile(source, out / f"08_{name}")
            copied.append(name)

    fresh = freshness(db)
    last = history[-1] if history else {}
    counts = last.get("counts", {})
    sources = {row["_id"]: row["n"] for row in db[COMPLAINTS].aggregate(
        [{"$group": {"_id": "$lineage.source_type", "n": {"$sum": 1}}}])}
    rerun_runs = [run for run in history if run.get("counts", {}).get("inserted") == 0
                  and run.get("counts", {}).get("updated") == 0]
    lines = [
        "# Part 3 (MongoDB serving layer) evidence",
        "",
        f"Generated {generated:%Y-%m-%d %H:%M} UTC by `python -m database.export_evidence` from the serving database.",
        "",
        "## Reconciliation at the latest load",
        "",
        "| Measure | Value |",
        "|---|---:|",
        f"| Part 2 `retained_count` | {counts.get('spark_retained_count', 'n/a'):,} |" if counts else "",
        f"| Parquet rows read | {counts.get('rows_read', 0):,} |",
        f"| Documents in `complaints` | {collections[COMPLAINTS]['documents']:,} |",
        f"| Total of `complaint_count` in `complaint_stats_monthly` | {stats_total(db):,} |",
        f"| Documents in `complaint_stats_monthly` | {collections[STATS]['documents']:,} |",
        f"| Latest load run | `{last.get('run_id', 'n/a')}` ({last.get('status', 'n/a')}) |",
        f"| Load source | `{last.get('source', 'n/a')}` |",
        f"| Complaints by source | {', '.join(f'{k}: {v:,}' for k, v in sorted(sources.items(), key=str))} |",
        f"| Load runs recorded / reruns with 0 inserted and 0 updated | {len(history)} / {len(rerun_runs)} |",
        f"| Latest complaint date | {_default(fresh['latest_date_received'])[:10]} |",
        f"| Part 2 quality status | {fresh['spark_quality_status']} ({', '.join(fresh['spark_warnings'] or []) or 'no warnings'}) |",
        "",
        "## Files",
        "",
        "| File | Content |",
        "|---|---|",
        "| `01_collections_indexes.json` | Collections, document counts, indexes, `$jsonSchema` validator |",
        "| `02_data_dictionary.md` | Complaint document fields, BSON types, coverage and examples |",
        "| `03_issue_group_mapping.md` | Category mapping: CFPB issue label → `issue_group`, with counts |",
        "| `04_sample_documents.json` | Sample curated complaints (historical and API), aggregate documents, latest load run |",
        "| `05_load_history.json` | Every load run: source, counts (inserted/updated/unchanged/pruned), checks |",
        "| `06_query_examples.md` | Every aggregation query: purpose, collection, pipeline, first rows |",
        "| `07_query_results.json` | Full results of every query and the freshness/completeness indicator |",
    ]
    if copied:
        lines.append("| `08_index_benchmark.md` / `.json` | Before/after index measurement |")
    else:
        lines.append("| (missing) `08_index_benchmark` | Run `python -m database.benchmark` first, then export again |")
    lines += ["", "Interpretation notes: counts are published CFPB complaints, not all borrowers; company figures "
              "are descriptive, not a quality ranking; the referral interval is not the company's resolution time."]
    (out / "README.md").write_text("\n".join(line for line in lines if line is not None) + "\n", encoding="utf-8")
    return out, copied


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db")
    parser.add_argument("--output", default=DEFAULT_OUTPUT)
    parser.add_argument("--run-dir", default=DEFAULT_RUN_DIR, help="Where database.benchmark saved its results")
    args = parser.parse_args(argv)
    db = get_db(args.db)
    if db[COMPLAINTS].estimated_document_count() == 0:
        print("The complaints collection is empty; run python -m database.load first", file=sys.stderr)
        return 2
    out, copied = export(db, args.output, args.run_dir)
    print(f"Evidence written to {out}")
    for path in sorted(out.iterdir()):
        print(f"  {path.name}")
    if not copied:
        print("NOTE: no benchmark results found; run python -m database.benchmark, then export again")
    return 0


if __name__ == "__main__":
    sys.exit(main())
