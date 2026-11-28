"""Aggregation queries for option 8: compare federal and private student loans by issue,
company response and timeliness, plus the common measures of brief section 7.

Dashboard filters (all optional; an empty list means "no filter"):
    date_from, date_to   first and last month included, "YYYY-MM"
    loan_types           ["Federal", "Private"]
    sub_products, issue_groups, issues, sub_issues, states, channels, companies
A value of "Missing" in any list selects records where that field is empty.

Comparison window (team decision): CFPB only accepted federal student-loan complaints from
February 2016, so queries start at COMPARISON_START ("2016-02") unless a date_from is given or
full_history=True. All complaints from 2012 onwards remain in MongoDB.

Where queries read: most read the small ``complaint_stats_monthly`` collection. A query switches
to the ``complaints`` collection automatically when a company or sub-issue filter is used (those
fields are not in the aggregate), and queries that need per-complaint values always read
``complaints``. Both sources give the same counts.

Run all queries and save the results as evidence:
    python -m database.queries --output data/database/query_results.json
"""
import argparse
import calendar
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from database.aggregates import MISSING, NEGATIVE_DAYS, VALID_DAYS, has_value, labelled
from database.config import COMPLAINTS, LOAD_RUNS, STATS, get_db

COMPARISON_START = "2016-02"
SOURCES = {
    "stats": {"collection": STATS, "date": "month_start", "count": "$complaint_count"},
    "complaints": {"collection": COMPLAINTS, "date": "date_received", "count": 1},
}
FILTER_FIELDS = {
    "loan_types": "loan_type", "sub_products": "sub_product", "issue_groups": "issue_group",
    "issues": "issue", "sub_issues": "sub_issue", "states": "state",
    "channels": "submitted_via", "companies": "company",
}
COMPLAINT_ONLY_FILTERS = ("companies", "sub_issues")


def _month_start(year_month):
    year, month = (int(part) for part in year_month.split("-"))
    return datetime(year, month, 1, tzinfo=timezone.utc)


def _next_month_start(year_month):
    start = _month_start(year_month)
    return datetime(start.year + (start.month == 12), start.month % 12 + 1, 1, tzinfo=timezone.utc)


def build_match(date_field, date_from=None, date_to=None, **categories):
    """Translate dashboard filters into a $match stage."""
    match = {}
    if date_from or date_to:
        match[date_field] = {}
        if date_from:
            match[date_field]["$gte"] = _month_start(date_from)
        if date_to:
            match[date_field]["$lt"] = _next_month_start(date_to)
    for name, values in categories.items():
        if name not in FILTER_FIELDS:
            raise ValueError(f"Unknown filter: {name}")
        if values:
            values = list(values)
            if MISSING in values:  # "Missing" is a label in the aggregate and null in complaints
                values = values + [None]
            match[FILTER_FIELDS[name]] = {"$in": values}
    return {"$match": match}


def _rate(numerator, denominator):
    return {"$cond": [{"$gt": [denominator, 0]}, {"$round": [{"$divide": [numerator, denominator]}, 4]}, None]}


def _share_within(src, group_field, value_field, **filters):
    """Raw count per (group, value) and the share of each value within its group."""
    return [
        build_match(src["date"], **filters),
        {"$group": {"_id": {"group": labelled(group_field), "value": labelled(value_field)},
                    "complaints": {"$sum": src["count"]}}},
        {"$group": {"_id": "$_id.group", "total": {"$sum": "$complaints"},
                    "values": {"$push": {"value": "$_id.value", "complaints": "$complaints"}}}},
        {"$unwind": "$values"},
        {"$project": {"_id": 0, group_field: "$_id", value_field: "$values.value",
                      "complaints": "$values.complaints", "group_total": "$total",
                      "share": _rate("$values.complaints", "$total")}},
        {"$sort": {group_field: 1, "complaints": -1, value_field: 1}},
    ]


def monthly_volume(src, **filters):
    """Q1. Complaints per month for each loan type (trend). The latest month is flagged partial."""
    return [
        build_match(src["date"], **filters),
        {"$group": {"_id": {"year_month": "$year_month", "loan_type": "$loan_type"},
                    "complaints": {"$sum": src["count"]}}},
        {"$project": {"_id": 0, "year_month": "$_id.year_month", "loan_type": "$_id.loan_type", "complaints": 1}},
        {"$sort": {"year_month": 1, "loan_type": 1}},
    ]


def yearly_volume(src, **filters):
    """Q1b. Complaints per year for each loan type, with the change from the previous year.
    Years not fully covered by the data or the selected window are flagged partial."""
    return [
        build_match(src["date"], **filters),
        {"$group": {"_id": {"year": "$year", "loan_type": "$loan_type"}, "complaints": {"$sum": src["count"]}}},
        {"$project": {"_id": 0, "year": "$_id.year", "loan_type": "$_id.loan_type", "complaints": 1}},
        {"$sort": {"loan_type": 1, "year": 1}},
    ]


def issue_group_mix(src, **filters):
    """Q2. Issue-group mix within each loan type (count and share). Groups merge renamed CFPB labels."""
    return _share_within(src, "loan_type", "issue_group", **filters)


def detailed_issue_mix(src, **filters):
    """Q2b. Issue mix with the original CFPB labels, for drill-down."""
    return _share_within(src, "loan_type", "issue", **filters)


def sub_issue_mix(src, **filters):
    """Q2c. Sub-issues within each (loan type, issue). Some issues have no sub-issue by design, so an
    empty sub-issue is labelled "No sub-issue" rather than treated as an error."""
    return [
        build_match(src["date"], **filters),
        {"$group": {"_id": {"loan_type": "$loan_type", "issue": labelled("issue"),
                            "sub_issue": labelled("sub_issue", "No sub-issue")},
                    "complaints": {"$sum": src["count"]}}},
        {"$group": {"_id": {"loan_type": "$_id.loan_type", "issue": "$_id.issue"},
                    "total": {"$sum": "$complaints"},
                    "values": {"$push": {"sub_issue": "$_id.sub_issue", "complaints": "$complaints"}}}},
        {"$unwind": "$values"},
        {"$project": {"_id": 0, "loan_type": "$_id.loan_type", "issue": "$_id.issue",
                      "sub_issue": "$values.sub_issue", "complaints": "$values.complaints",
                      "issue_total": "$total", "share_within_issue": _rate("$values.complaints", "$total")}},
        {"$sort": {"loan_type": 1, "issue_total": -1, "issue": 1, "complaints": -1}},
    ]


def response_mix(src, **filters):
    """Q3. Company response categories within each loan type (count and share)."""
    return _share_within(src, "loan_type", "company_response_to_consumer", **filters)


def timely_rate(src, **filters):
    """Q4. Timely rate = Yes / (Yes + No). Other and missing values are counted separately and are
    not in the denominator."""
    count = src["count"]
    return [
        build_match(src["date"], **filters),
        {"$group": {
            "_id": "$loan_type",
            "complaints": {"$sum": count},
            "timely_yes": {"$sum": {"$cond": [{"$eq": ["$timely_response", "Yes"]}, count, 0]}},
            "timely_no": {"$sum": {"$cond": [{"$eq": ["$timely_response", "No"]}, count, 0]}},
        }},
        {"$project": {
            "_id": 0, "loan_type": "$_id", "complaints": 1, "timely_yes": 1, "timely_no": 1,
            "excluded_other_or_missing": {"$subtract": ["$complaints", {"$add": ["$timely_yes", "$timely_no"]}]},
            "timely_rate": _rate("$timely_yes", {"$add": ["$timely_yes", "$timely_no"]}),
        }},
        {"$sort": {"loan_type": 1}},
    ]


def state_distribution(src, **filters):
    """Q5. Complaints by state for each loan type, with each state's share of that loan type.
    Records without a state appear as "Missing". Counts are not adjusted for population."""
    return _share_within(src, "loan_type", "state", **filters)


def channel_mix(src, **filters):
    """Q6. Submission channel (web, phone, referral, ...) within each loan type."""
    return _share_within(src, "loan_type", "submitted_via", **filters)


def referral_interval(src, **filters):
    """Q7. Days from CFPB receipt to referral to the company, per loan type.
    Valid = 0 days or more. Negative and missing intervals are counted separately and excluded
    from the average and percentiles. This is not the company's resolution time."""
    valid_days = {"$cond": [VALID_DAYS, "$days_to_company", None]}
    return [
        build_match(src["date"], **filters),
        {"$project": {"loan_type": 1, "days_to_company": 1, "valid_days": valid_days}},
        {"$group": {
            "_id": "$loan_type",
            "complaints": {"$sum": 1},
            "valid_intervals": {"$sum": {"$cond": [VALID_DAYS, 1, 0]}},
            "negative_intervals": {"$sum": {"$cond": [NEGATIVE_DAYS, 1, 0]}},
            "missing_intervals": {"$sum": {"$cond": [has_value("days_to_company"), 0, 1]}},
            "same_day": {"$sum": {"$cond": [{"$and": [VALID_DAYS, {"$eq": ["$days_to_company", 0]}]}, 1, 0]}},
            "avg_days": {"$avg": "$valid_days"},
            "percentiles": {"$percentile": {"input": "$valid_days", "p": [0.5, 0.9], "method": "approximate"}},
            "max_days": {"$max": "$valid_days"},
        }},
        {"$project": {
            "_id": 0, "loan_type": "$_id", "complaints": 1, "valid_intervals": 1, "negative_intervals": 1,
            "missing_intervals": 1, "avg_days": {"$round": ["$avg_days", 2]},
            "median_days": {"$arrayElemAt": ["$percentiles", 0]},
            "p90_days": {"$arrayElemAt": ["$percentiles", 1]}, "max_days": 1,
            "same_day_share": _rate("$same_day", "$valid_intervals"),
        }},
        {"$sort": {"loan_type": 1}},
    ]


def companies_by_volume(src, limit=10, **filters):
    """Q8. Companies with the most published complaints, with timely rate and referral interval.
    Descriptive only: more complaints can mean more customers, so this is not a quality ranking."""
    return [
        build_match(src["date"], **filters),
        {"$group": {
            "_id": labelled("company"),
            "complaints": {"$sum": 1},
            "federal": {"$sum": {"$cond": [{"$eq": ["$loan_type", "Federal"]}, 1, 0]}},
            "private": {"$sum": {"$cond": [{"$eq": ["$loan_type", "Private"]}, 1, 0]}},
            "timely_yes": {"$sum": {"$cond": [{"$eq": ["$timely_response", "Yes"]}, 1, 0]}},
            "timely_no": {"$sum": {"$cond": [{"$eq": ["$timely_response", "No"]}, 1, 0]}},
            "avg_days": {"$avg": {"$cond": [VALID_DAYS, "$days_to_company", None]}},
        }},
        {"$sort": {"complaints": -1, "_id": 1}},
        {"$limit": limit},
        {"$project": {"_id": 0, "company": "$_id", "complaints": 1, "federal": 1, "private": 1,
                      "timely_yes": 1, "timely_no": 1,
                      "timely_rate": _rate("$timely_yes", {"$add": ["$timely_yes", "$timely_no"]}),
                      "avg_days_to_company": {"$round": ["$avg_days", 2]}}},
    ]


# name -> (builder, preferred source). "stats" queries fall back to complaints for company/sub-issue filters.
QUERIES = {
    "q1_monthly_volume_by_loan_type": (monthly_volume, "stats"),
    "q1b_yearly_volume_by_loan_type": (yearly_volume, "stats"),
    "q2_issue_group_mix_by_loan_type": (issue_group_mix, "stats"),
    "q2b_detailed_issue_mix_by_loan_type": (detailed_issue_mix, "stats"),
    "q2c_sub_issue_mix_by_loan_type": (sub_issue_mix, "complaints"),
    "q3_response_mix_by_loan_type": (response_mix, "stats"),
    "q4_timely_rate_by_loan_type": (timely_rate, "stats"),
    "q5_state_distribution_by_loan_type": (state_distribution, "stats"),
    "q6_channel_mix_by_loan_type": (channel_mix, "stats"),
    "q7_referral_interval_by_loan_type": (referral_interval, "complaints"),
    "q8_companies_by_volume": (companies_by_volume, "complaints"),
}


def comparison_filters(full_history=False, **filters):
    """Apply the 2016-02 comparison start unless a date_from was given or full history is requested."""
    filters = {name: value for name, value in filters.items() if value}
    if not full_history and not filters.get("date_from"):
        filters["date_from"] = COMPARISON_START
    return filters


def pipeline_for(name, full_history=False, source=None, **filters):
    """Return (collection name, pipeline) for a query, choosing the collection that can apply the filters."""
    builder, preferred = QUERIES[name]
    filters = comparison_filters(full_history, **filters)
    if source is None:
        source = preferred
        if preferred == "stats" and any(filters.get(name) for name in COMPLAINT_ONLY_FILTERS):
            source = "complaints"
    src = SOURCES[source]
    return src["collection"], builder(src, **filters), filters


def data_window(db):
    """First and latest date_received in the complaint collection."""
    first = db[COMPLAINTS].find_one({}, {"date_received": 1}, sort=[("date_received", 1)])
    last = db[COMPLAINTS].find_one({}, {"date_received": 1}, sort=[("date_received", -1)])
    return (first["date_received"] if first else None, last["date_received"] if last else None)


def _flag_partial(name, rows, filters, window):
    """Mark periods that the data or the selected window does not fully cover (brief section 7)."""
    first, last = window
    if not rows or last is None or name not in ("q1_monthly_volume_by_loan_type", "q1b_yearly_volume_by_loan_type"):
        return rows
    start = _month_start(filters["date_from"]) if filters.get("date_from") else first
    start = max(start, first)
    end = last
    cut_year = None
    if filters.get("date_to"):
        to_end = _next_month_start(filters["date_to"])
        if to_end <= last:
            end = None  # the window ends before the latest data, so its last month is complete
            if not filters["date_to"].endswith("-12"):
                cut_year = int(filters["date_to"][:4])  # ...but a year cut before December is partial
    last_day_of_month = calendar.monthrange(last.year, last.month)[1]
    if name == "q1_monthly_volume_by_loan_type":
        for row in rows:
            row["partial"] = bool(end and row["year_month"] == f"{last.year}-{last.month:02d}"
                                  and last.day < last_day_of_month)
    else:
        previous = {}
        for row in rows:
            year = row["year"]
            starts_late = year == start.year and (start.month, start.day) != (1, 1)
            ends_early = bool(end) and year == last.year and (last.month, last.day) != (12, 31)
            row["partial"] = starts_late or ends_early or year == cut_year
            before = previous.get(row["loan_type"])
            comparable = before is not None and not before["partial"] and not row["partial"]
            row["change_from_previous_year"] = (round((row["complaints"] - before["complaints"])
                                                      / before["complaints"], 4)
                                                if comparable and before["complaints"] else None)
            previous[row["loan_type"]] = row
    return rows


def run_query(db, name, full_history=False, source=None, **filters):
    collection, pipeline, applied = pipeline_for(name, full_history, source, **filters)
    rows = list(db[collection].aggregate(pipeline, allowDiskUse=True))
    return _flag_partial(name, rows, applied, data_window(db))


def freshness(db):
    """Freshness and quality indicator: latest complaint date, latest successful load and the
    field completeness reported by Part 2 for the data that was loaded."""
    first, latest = data_window(db)
    last_run = db[LOAD_RUNS].find_one({"status": "pass"}, sort=[("finished_at", -1)])
    spark = (last_run or {}).get("spark_quality") or {}
    return {
        "first_date_received": first,
        "latest_date_received": latest,
        "serving_refresh_utc": last_run["finished_at"] if last_run else None,
        "last_load_run_id": last_run["run_id"] if last_run else None,
        "last_load_source": last_run.get("source") if last_run else None,
        "complaints_loaded": db[COMPLAINTS].estimated_document_count(),
        "spark_quality_status": spark.get("status"),
        "spark_warnings": spark.get("warnings"),
        "latest_successful_ingestion_utc": (spark.get("freshness") or {}).get("latest_successful_ingestion_utc"),
        "field_completeness": spark.get("field_completeness"),
    }


def _json_default(value):
    return value.isoformat() if isinstance(value, datetime) else str(value)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db")
    parser.add_argument("--date-from", help="First month, YYYY-MM")
    parser.add_argument("--date-to", help="Last month, YYYY-MM")
    for flag, dest in (("--loan-type", "loan_types"), ("--sub-product", "sub_products"),
                       ("--issue-group", "issue_groups"), ("--issue", "issues"), ("--sub-issue", "sub_issues"),
                       ("--state", "states"), ("--channel", "channels"), ("--company", "companies")):
        parser.add_argument(flag, action="append", dest=dest)
    parser.add_argument("--full-history", action="store_true",
                        help=f"Include complaints before {COMPARISON_START} (no federal complaints exist then)")
    parser.add_argument("--output", default="data/database/query_results.json")
    args = parser.parse_args(argv)

    db = get_db(args.db)
    filters = {name: getattr(args, name) for name in FILTER_FIELDS}
    filters.update({"date_from": args.date_from, "date_to": args.date_to})
    applied = comparison_filters(args.full_history, **filters)
    results = {"filters_applied": applied, "full_history": args.full_history, "freshness": freshness(db)}
    for name in QUERIES:
        results[name] = run_query(db, name, full_history=args.full_history, **filters)
        print(f"{name}: {len(results[name])} rows")
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(results, indent=2, default=_json_default) + "\n", encoding="utf-8")
    print(f"Saved query results to {output}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
