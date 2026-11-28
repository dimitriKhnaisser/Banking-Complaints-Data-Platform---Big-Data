"""Build the dashboard aggregate collection from the complaint collection.

``complaint_stats_monthly`` holds one document per combination of month, loan type, sub-product,
issue, state, company response and timely-response value. The dashboard reads these small documents
instead of scanning individual complaints, and every dashboard filter is a field here.

The collection is rebuilt in full with ``$out`` after each load, so it always reflects the
complaints that feed it. ``$out`` swaps the new collection in when the pipeline finishes and keeps
the indexes defined on the previous collection.
"""
from serving.config import COMPLAINTS, STATS

GROUP_FIELDS = (
    "year_month", "loan_type", "sub_product", "issue", "state",
    "company_response_to_consumer", "timely_response",
)


def stats_pipeline(target=STATS):
    group_id = {field: f"${field}" for field in GROUP_FIELDS}
    group_id.update({"year": "$year", "month": "$month"})
    project = {field: f"$_id.{field}" for field in GROUP_FIELDS}
    project.update({
        "_id": 0,
        "month_start": {"$dateFromParts": {"year": "$_id.year", "month": "$_id.month", "day": 1}},
        "complaint_count": 1,
        "days_to_company_sum": 1,
        "days_to_company_n": 1,
    })
    return [
        {"$group": {
            "_id": group_id,
            "complaint_count": {"$sum": 1},
            "days_to_company_sum": {"$sum": {"$ifNull": ["$days_to_company", 0]}},
            # Counts only complaints that have a referral interval, so averages ignore nulls.
            "days_to_company_n": {"$sum": {"$cond": [
                {"$eq": [{"$ifNull": ["$days_to_company", None]}, None]}, 0, 1]}},
        }},
        {"$project": project},
        {"$out": target},
    ]


def rebuild_stats(db, source=COMPLAINTS, target=STATS):
    """Recompute the aggregate collection from the complaint collection; return its total count."""
    list(db[source].aggregate(stats_pipeline(target), allowDiskUse=True))
    return stats_total(db, target)


def stats_total(db, target=STATS):
    result = list(db[target].aggregate([{"$group": {"_id": None, "total": {"$sum": "$complaint_count"}}}]))
    return result[0]["total"] if result else 0
