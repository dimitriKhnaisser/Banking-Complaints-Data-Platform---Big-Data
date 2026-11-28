"""Index definitions, chosen from the dashboard's filters: date range, loan type, state,
issue group, issue, company, submission channel.

Compound indexes put the equality filter first and the date range second (equality, sort, range),
so a query such as "Federal complaints between two dates" reads only the matching index range.
"""
from pymongo import ASCENDING, DESCENDING

from database.config import COMPLAINTS, LOAD_RUNS, STATS

COMPLAINT_INDEXES = [
    {"keys": [("complaint_id", ASCENDING)], "name": "uniq_complaint_id", "unique": True},
    {"keys": [("date_received", ASCENDING)], "name": "date_received"},
    {"keys": [("loan_type", ASCENDING), ("date_received", ASCENDING)], "name": "loan_type_date"},
    {"keys": [("state", ASCENDING), ("date_received", ASCENDING)], "name": "state_date"},
    {"keys": [("issue_group", ASCENDING), ("date_received", ASCENDING)], "name": "issue_group_date"},
    {"keys": [("issue", ASCENDING), ("date_received", ASCENDING)], "name": "issue_date"},
    {"keys": [("company", ASCENDING), ("date_received", ASCENDING)], "name": "company_date"},
    {"keys": [("submitted_via", ASCENDING), ("date_received", ASCENDING)], "name": "channel_date"},
]

STATS_INDEXES = [
    {"keys": [("month_start", ASCENDING)], "name": "month_start"},
    {"keys": [("loan_type", ASCENDING), ("month_start", ASCENDING)], "name": "loan_type_month"},
    {"keys": [("state", ASCENDING), ("month_start", ASCENDING)], "name": "state_month"},
    {"keys": [("issue_group", ASCENDING), ("month_start", ASCENDING)], "name": "issue_group_month"},
    {"keys": [("issue", ASCENDING), ("month_start", ASCENDING)], "name": "issue_month"},
    {"keys": [("submitted_via", ASCENDING), ("month_start", ASCENDING)], "name": "channel_month"},
]

LOAD_RUN_INDEXES = [
    {"keys": [("finished_at", DESCENDING)], "name": "finished_at_desc"},
]


def _create(collection, specs):
    for spec in specs:
        options = {key: value for key, value in spec.items() if key != "keys"}
        collection.create_index(spec["keys"], **options)


def ensure_complaint_indexes(db, collection_name=COMPLAINTS, include_unique=True):
    specs = COMPLAINT_INDEXES if include_unique else [s for s in COMPLAINT_INDEXES if not s.get("unique")]
    _create(db[collection_name], specs)


def ensure_indexes(db):
    """Create every serving index. create_index is idempotent, so this is safe on every run."""
    ensure_complaint_indexes(db)
    _create(db[STATS], STATS_INDEXES)
    _create(db[LOAD_RUNS], LOAD_RUN_INDEXES)


def describe_indexes(db):
    return {
        name: sorted(db[name].index_information())
        for name in (COMPLAINTS, STATS, LOAD_RUNS)
    }
