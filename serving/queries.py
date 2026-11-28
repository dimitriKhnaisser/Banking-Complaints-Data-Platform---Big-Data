"""Aggregation queries for option 8: compare federal and private student loans by issue,
company response and timeliness.

Every query takes the same optional dashboard filters:
    date_from, date_to   first and last month included, as "YYYY-MM"
    loan_types           e.g. ["Federal", "Private"]
    states, issues       lists of exact values

Queries 1-5 read ``complaint_stats_monthly`` (small, pre-aggregated). Query 6 needs per-complaint
values (referral delay per company) and reads ``complaints``. Query 7 is the freshness indicator.

Run all of them and save the results as evidence:
    python -m serving.queries --output data/serving/query_results.json
"""
import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from serving.config import COMPLAINTS, LOAD_RUNS, STATS, get_db


def _month_start(year_month):
    year, month = (int(part) for part in year_month.split("-"))
    return datetime(year, month, 1, tzinfo=timezone.utc)


def _next_month_start(year_month):
    start = _month_start(year_month)
    return datetime(start.year + (start.month == 12), start.month % 12 + 1, 1, tzinfo=timezone.utc)


def build_match(date_field, date_from=None, date_to=None, loan_types=None, states=None, issues=None):
    """Translate dashboard filters into a $match stage. Empty lists mean 'no filter'."""
    match = {}
    if date_from or date_to:
        match[date_field] = {}
        if date_from:
            match[date_field]["$gte"] = _month_start(date_from)
        if date_to:
            match[date_field]["$lt"] = _next_month_start(date_to)
    if loan_types:
        match["loan_type"] = {"$in": list(loan_types)}
    if states:
        match["state"] = {"$in": list(states)}
    if issues:
        match["issue"] = {"$in": list(issues)}
    return {"$match": match}


def _share_within(group_field, value_field, **filters):
    """Count per (group, value) and the share of each value within its group."""
    return [
        build_match("month_start", **filters),
        {"$group": {"_id": {"group": f"${group_field}", "value": f"${value_field}"},
                    "complaints": {"$sum": "$complaint_count"}}},
        {"$group": {"_id": "$_id.group", "total": {"$sum": "$complaints"},
                    "values": {"$push": {"value": "$_id.value", "complaints": "$complaints"}}}},
        {"$unwind": "$values"},
        {"$project": {"_id": 0, group_field: "$_id", value_field: "$values.value",
                      "complaints": "$values.complaints",
                      "share": {"$round": [{"$divide": ["$values.complaints", "$total"]}, 4]}}},
        {"$sort": {group_field: 1, "complaints": -1}},
    ]


def monthly_volume_by_loan_type(**filters):
    """Q1. Complaints per month for each loan type (trend line)."""
    return [
        build_match("month_start", **filters),
        {"$group": {"_id": {"month_start": "$month_start", "loan_type": "$loan_type"},
                    "complaints": {"$sum": "$complaint_count"}}},
        {"$project": {"_id": 0, "month_start": "$_id.month_start", "loan_type": "$_id.loan_type",
                      "complaints": 1}},
        {"$sort": {"month_start": 1, "loan_type": 1}},
    ]


def issue_mix_by_loan_type(**filters):
    """Q2. Share of each issue within federal and within private loan complaints."""
    return _share_within("loan_type", "issue", **filters)


def response_mix_by_loan_type(**filters):
    """Q3. Share of each company response category within each loan type."""
    return _share_within("loan_type", "company_response_to_consumer", **filters)


def timely_rate_by_loan_type(**filters):
    """Q4. Timely response rate = Yes / (Yes + No). Other or missing values are counted separately
    and excluded from the denominator, as Part 2's quality notes require."""
    return [
        build_match("month_start", **filters),
        {"$group": {
            "_id": "$loan_type",
            "complaints": {"$sum": "$complaint_count"},
            "timely_yes": {"$sum": {"$cond": [{"$eq": ["$timely_response", "Yes"]}, "$complaint_count", 0]}},
            "timely_no": {"$sum": {"$cond": [{"$eq": ["$timely_response", "No"]}, "$complaint_count", 0]}},
        }},
        {"$project": {
            "_id": 0, "loan_type": "$_id", "complaints": 1, "timely_yes": 1, "timely_no": 1,
            "excluded_other_or_missing": {"$subtract": ["$complaints", {"$add": ["$timely_yes", "$timely_no"]}]},
            "timely_rate": {"$cond": [
                {"$gt": [{"$add": ["$timely_yes", "$timely_no"]}, 0]},
                {"$round": [{"$divide": ["$timely_yes", {"$add": ["$timely_yes", "$timely_no"]}]}, 4]},
                None]},
        }},
        {"$sort": {"loan_type": 1}},
    ]


def top_states(limit=10, **filters):
    """Q5. States with the most complaints, split by loan type."""
    return [
        build_match("month_start", **filters),
        {"$group": {"_id": "$state", "complaints": {"$sum": "$complaint_count"},
                    "federal": {"$sum": {"$cond": [{"$eq": ["$loan_type", "Federal"]}, "$complaint_count", 0]}},
                    "private": {"$sum": {"$cond": [{"$eq": ["$loan_type", "Private"]}, "$complaint_count", 0]}}}},
        {"$sort": {"complaints": -1, "_id": 1}},
        {"$limit": limit},
        {"$project": {"_id": 0, "state": "$_id", "complaints": 1, "federal": 1, "private": 1}},
    ]


def top_companies_by_timeliness(limit=10, **filters):
    """Q6. Companies with the most complaints, with their timely-response rate, average days from
    receipt to referral, and the share of complaints referred on the day they were received.

    Delay averages and same-day shares only count complaints that have a referral date.
    """
    has_delay = {"$ne": [{"$ifNull": ["$days_to_company", None]}, None]}
    return [
        build_match("date_received", **filters),
        {"$group": {
            "_id": "$company",
            "complaints": {"$sum": 1},
            "timely_yes": {"$sum": {"$cond": [{"$eq": ["$timely_response", "Yes"]}, 1, 0]}},
            "timely_no": {"$sum": {"$cond": [{"$eq": ["$timely_response", "No"]}, 1, 0]}},
            "avg_days_to_company": {"$avg": "$days_to_company"},
            "with_referral_date": {"$sum": {"$cond": [has_delay, 1, 0]}},
            "referred_same_day": {"$sum": {"$cond": [
                {"$and": [has_delay, {"$eq": ["$days_to_company", 0]}]}, 1, 0]}},
        }},
        {"$sort": {"complaints": -1, "_id": 1}},
        {"$limit": limit},
        {"$project": {
            "_id": 0, "company": "$_id", "complaints": 1, "timely_yes": 1, "timely_no": 1,
            "timely_rate": {"$cond": [
                {"$gt": [{"$add": ["$timely_yes", "$timely_no"]}, 0]},
                {"$round": [{"$divide": ["$timely_yes", {"$add": ["$timely_yes", "$timely_no"]}]}, 4]},
                None]},
            "avg_days_to_company": {"$round": ["$avg_days_to_company", 2]},
            "same_day_referral_share": {"$cond": [
                {"$gt": ["$with_referral_date", 0]},
                {"$round": [{"$divide": ["$referred_same_day", "$with_referral_date"]}, 4]},
                None]},
        }},
    ]


QUERIES = {
    "q1_monthly_volume_by_loan_type": (STATS, monthly_volume_by_loan_type),
    "q2_issue_mix_by_loan_type": (STATS, issue_mix_by_loan_type),
    "q3_response_mix_by_loan_type": (STATS, response_mix_by_loan_type),
    "q4_timely_rate_by_loan_type": (STATS, timely_rate_by_loan_type),
    "q5_top_states": (STATS, top_states),
    "q6_top_companies_by_timeliness": (COMPLAINTS, top_companies_by_timeliness),
}


def run_query(db, name, **filters):
    collection, builder = QUERIES[name]
    return list(db[collection].aggregate(builder(**filters), allowDiskUse=True))


def freshness(db):
    """Q7. Data freshness for the dashboard: latest complaint date and latest successful load."""
    latest = db[COMPLAINTS].find_one({}, {"date_received": 1}, sort=[("date_received", -1)])
    last_run = db[LOAD_RUNS].find_one({"status": "pass"}, sort=[("finished_at", -1)])
    return {
        "latest_date_received": latest["date_received"] if latest else None,
        "serving_refresh_utc": last_run["finished_at"] if last_run else None,
        "last_load_run_id": last_run["run_id"] if last_run else None,
        "complaints_loaded": db[COMPLAINTS].estimated_document_count(),
    }


def _json_default(value):
    return value.isoformat() if isinstance(value, datetime) else str(value)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db")
    parser.add_argument("--date-from", help="First month, YYYY-MM")
    parser.add_argument("--date-to", help="Last month, YYYY-MM")
    parser.add_argument("--loan-type", action="append", dest="loan_types")
    parser.add_argument("--state", action="append", dest="states")
    parser.add_argument("--issue", action="append", dest="issues")
    parser.add_argument("--output", default="data/serving/query_results.json")
    args = parser.parse_args(argv)

    db = get_db(args.db)
    filters = {"date_from": args.date_from, "date_to": args.date_to, "loan_types": args.loan_types,
               "states": args.states, "issues": args.issues}
    results = {"filters": filters, "freshness": freshness(db)}
    for name in QUERIES:
        results[name] = run_query(db, name, **filters)
        print(f"{name}: {len(results[name])} rows")
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(results, indent=2, default=_json_default) + "\n", encoding="utf-8")
    print(f"Saved query results to {output}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
