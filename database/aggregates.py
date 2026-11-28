"""Build the dashboard aggregate collection from the complaint collection.

``complaint_stats_monthly`` holds one document per combination of month, loan type, sub-product,
issue group, issue, state, submission channel, company response and timely-response value, with:

    complaint_count          complaints in the group
    days_valid_sum / _n      sum and count of receipt-to-referral intervals that are 0 days or more
    days_negative_n          intervals below 0 (invalid: referral before receipt)
    days_missing_n           complaints with no referral date, so no interval

Missing category values are stored as the label "Missing", so the dashboard can show and filter
them instead of silently dropping them (brief section 7: "account for missing values").

The collection is rebuilt in full with ``$out`` after each load, so it always reflects the
complaints that feed it. ``$out`` swaps the new collection in when the pipeline finishes and keeps
the indexes defined on the previous collection.
"""
from database.config import COMPLAINTS, STATS

MISSING = "Missing"
# Category fields of the aggregate; those that can be empty are labelled "Missing".
REQUIRED_FIELDS = ("year_month", "loan_type", "issue_group")
OPTIONAL_FIELDS = ("sub_product", "issue", "state", "submitted_via",
                   "company_response_to_consumer", "timely_response")
GROUP_FIELDS = REQUIRED_FIELDS + OPTIONAL_FIELDS


def labelled(field, missing=MISSING):
    """Field value, or the 'Missing' label when it is null or absent."""
    return {"$ifNull": [f"${field}", missing]}


def has_value(field):
    """True when the field holds a value. Needed because null sorts below numbers in MongoDB,
    so a plain "less than 0" test would wrongly count a missing interval as negative."""
    return {"$ne": [{"$ifNull": [f"${field}", None]}, None]}


VALID_DAYS = {"$and": [has_value("days_to_company"), {"$gte": ["$days_to_company", 0]}]}
NEGATIVE_DAYS = {"$and": [has_value("days_to_company"), {"$lt": ["$days_to_company", 0]}]}


def stats_pipeline(target=STATS):
    group_id = {field: f"${field}" for field in REQUIRED_FIELDS}
    group_id.update({field: labelled(field) for field in OPTIONAL_FIELDS})
    group_id.update({"year": "$year", "month": "$month"})
    project = {field: f"$_id.{field}" for field in GROUP_FIELDS}
    project.update({
        "_id": 0,
        "year": "$_id.year",
        "month_start": {"$dateFromParts": {"year": "$_id.year", "month": "$_id.month", "day": 1}},
        "complaint_count": 1, "days_valid_sum": 1, "days_valid_n": 1,
        "days_negative_n": 1, "days_missing_n": 1,
    })
    return [
        {"$group": {
            "_id": group_id,
            "complaint_count": {"$sum": 1},
            "days_valid_sum": {"$sum": {"$cond": [VALID_DAYS, "$days_to_company", 0]}},
            "days_valid_n": {"$sum": {"$cond": [VALID_DAYS, 1, 0]}},
            "days_negative_n": {"$sum": {"$cond": [NEGATIVE_DAYS, 1, 0]}},
            "days_missing_n": {"$sum": {"$cond": [has_value("days_to_company"), 0, 1]}},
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
