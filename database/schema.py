"""Turn one curated Parquet row (Part 2 output) into one MongoDB complaint document.

Document model (collection ``complaints``):

    _id                     string   Complaint ID (stable business key, unique)
    complaint_id            string   Same value, kept as a normal field with its own unique index
    date_received           date     BSON Date at 00:00 UTC (see README: date type choice)
    date_sent_to_company    date     BSON Date at 00:00 UTC, or null
    year, month             int
    year_month              string   "YYYY-MM"
    loan_type               string   "Federal", "Private" or "Unspecified" (derived from sub_product)
    issue_group             string   Issue category that merges CFPB's renamed issue labels (see ISSUE_GROUPS)
    product, sub_product, issue, sub_issue, company, state, zip_code, submitted_via, tags,
    consumer_consent_provided, company_response_to_consumer, timely_response,
    consumer_disputed, company_public_response, consumer_complaint_narrative   string or null
    days_to_company         int or null
    quality                 {missing_date_sent_to_company, negative_referral_interval, suspicious_reason}
    source_labels           original labels before Spark standardisation
    lineage                 {source_type, source_run_id, ingest_date, run_completed_at, source_file}

Nothing run-specific (such as a load timestamp) is stored in a complaint document, so loading the
same curated data twice leaves every document unchanged. Run metadata lives in ``load_runs``.
"""
import math
from datetime import date, datetime, timezone

TOP_LEVEL_TEXT = (
    "product", "sub_product", "issue", "sub_issue", "company", "state", "zip_code",
    "submitted_via", "tags", "consumer_consent_provided", "company_response_to_consumer",
    "timely_response", "consumer_disputed", "company_public_response",
    "consumer_complaint_narrative", "year_month",
)
SOURCE_LABELS = {
    "product": "product_source",
    "sub_product": "sub_product_source",
    "issue": "issue_source",
    "date_received": "date_received_source",
    "date_sent_to_company": "date_sent_to_company_source",
}
LINEAGE = ("source_type", "source_run_id", "ingest_date", "run_completed_at", "source_file")
LOAN_TYPES = ("Federal", "Private", "Unspecified")

# Team decision (option A): group issue labels that CFPB renamed over time, so one real problem is
# counted once. Keys are lower-case labels with straight apostrophes. The original ``issue`` is kept.
LENDER = "Dealing with lender or servicer"
REPAYMENT = "Repayment difficulty"
GETTING = "Getting a loan"
CREDIT = "Credit reporting"
OTHER = "Other"
ISSUE_GROUPS = {
    # Current label and its pre-2017 equivalents
    "dealing with your lender or servicer": LENDER,
    "dealing with my lender or servicer": LENDER,
    "repaying your loan": LENDER,  # pre-2017: problems with how payments are handled by the servicer
    "struggling to repay your loan": REPAYMENT,
    "can't repay my loan": REPAYMENT,
    "problems when you are unable to pay": REPAYMENT,  # pre-2017
    "getting a loan": GETTING,
    # Credit-report issues filed against student loan companies
    "incorrect information on your report": CREDIT,
    "improper use of your report": CREDIT,
    "problem with a credit reporting company's investigation into an existing problem": CREDIT,
    "problem with a company's investigation into an existing problem": CREDIT,
    "credit monitoring or identity theft protection services": CREDIT,
    "problem with fraud alerts or security freezes": CREDIT,
    "unable to get your credit report or credit score": CREDIT,
    "problem with credit report or credit score": CREDIT,
    # Smaller student-loan issues kept together
    "issue with income share agreement": OTHER,
    "issue where my lender is my school": OTHER,
}
ISSUE_GROUP_VALUES = (LENDER, REPAYMENT, GETTING, CREDIT, OTHER)


def clean(value):
    """Normalise empty strings and NaN to None; leave other values unchanged."""
    if value is None:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    if isinstance(value, str):
        value = value.strip()
        return value or None
    return value


def to_utc_datetime(value):
    """Store calendar dates as BSON Dates at midnight UTC so range filters and date operators work."""
    value = clean(value)
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day, tzinfo=timezone.utc)
    if isinstance(value, str):
        return datetime.strptime(value[:10], "%Y-%m-%d").replace(tzinfo=timezone.utc)
    raise TypeError(f"Unsupported date value: {value!r}")


def loan_type(sub_product):
    """Classify a student-loan sub-product as Federal or Private for the option 8 comparison.

    "Non-federal student loan" (an older CFPB label) is private, so it is checked before "federal".
    """
    label = (clean(sub_product) or "").lower()
    if "non-federal" in label or "private" in label:
        return "Private"
    if "federal" in label:
        return "Federal"
    return "Unspecified"


def issue_group(issue):
    """Map an issue label to its group. Unknown labels go to "Other" and are listed in the load report."""
    label = (clean(issue) or "").lower().replace("\u2019", "'")
    return ISSUE_GROUPS.get(label, OTHER)


def to_int(value):
    value = clean(value)
    return None if value is None else int(value)


def to_document(row):
    complaint_id = clean(row.get("complaint_id"))
    if complaint_id is None:
        raise ValueError("Curated row has no complaint_id")
    complaint_id = str(complaint_id)
    doc = {
        "_id": complaint_id,
        "complaint_id": complaint_id,
        "date_received": to_utc_datetime(row.get("date_received")),
        "date_sent_to_company": to_utc_datetime(row.get("date_sent_to_company")),
        "year": to_int(row.get("year")),
        "month": to_int(row.get("month")),
        "days_to_company": to_int(row.get("days_to_company")),
        "loan_type": loan_type(row.get("sub_product")),
        "issue_group": issue_group(row.get("issue")),
    }
    if doc["date_received"] is None:
        raise ValueError(f"Curated complaint {complaint_id} has no date_received")
    for field in TOP_LEVEL_TEXT:
        doc[field] = clean(row.get(field))
    doc["quality"] = {
        "missing_date_sent_to_company": clean(row.get("missing_date_sent_to_company")),
        "negative_referral_interval": clean(row.get("negative_referral_interval")),
        "suspicious_reason": clean(row.get("suspicious_reason")),
    }
    doc["source_labels"] = {name: clean(row.get(column)) for name, column in SOURCE_LABELS.items()}
    doc["lineage"] = {name: clean(row.get(name)) for name in LINEAGE}
    return doc


# Server-side validation for the complaints collection. "moderate" checks inserts and updates
# of documents that already pass, without blocking work on older documents.
COMPLAINT_VALIDATOR = {
    "$jsonSchema": {
        "bsonType": "object",
        "required": ["_id", "complaint_id", "date_received", "product", "loan_type", "issue_group",
                     "year", "month", "year_month"],
        "properties": {
            "_id": {"bsonType": "string"},
            "complaint_id": {"bsonType": "string"},
            "date_received": {"bsonType": "date"},
            "date_sent_to_company": {"bsonType": ["date", "null"]},
            "product": {"bsonType": "string"},
            "loan_type": {"enum": list(LOAN_TYPES)},
            "issue_group": {"enum": list(ISSUE_GROUP_VALUES)},
            "year": {"bsonType": "int"},
            "month": {"bsonType": "int", "minimum": 1, "maximum": 12},
            "year_month": {"bsonType": "string", "pattern": "^[0-9]{4}-[0-9]{2}$"},
            "days_to_company": {"bsonType": ["int", "long", "null"]},
            "timely_response": {"bsonType": ["string", "null"]},
            "state": {"bsonType": ["string", "null"]},
        },
    }
}
