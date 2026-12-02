
import argparse
import sys
from pathlib import Path

import pandas as pd


# ============================================================
# 1. PROJECT PATHS AND SETTINGS
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# Use the same team rules as the MongoDB serving layer (Part 3), so the
# analysis, the database and the dashboard report the same numbers:
# - loan_type: "Non-federal student loan" is counted as Private;
# - issue_group: merges issue labels that CFPB renamed over time;
# - comparisons start in February 2016 (no federal complaints before then).
from database.queries import COMPARISON_START  # noqa: E402
from database.schema import issue_group, loan_type  # noqa: E402

parser = argparse.ArgumentParser(description="Student loan complaint analysis")
parser.add_argument(
    "--full-history",
    action="store_true",
    help=f"Include complaints before {COMPARISON_START}",
)
parser.add_argument(
    "--input",
    default=PROJECT_ROOT / "data" / "curated" / "cfpb" / "curated",
    type=Path,
    help="Curated Parquet folder (default: data/curated/cfpb/curated)",
)
parser.add_argument(
    "--output",
    default=PROJECT_ROOT / "analytics" / "outputs",
    type=Path,
    help="Folder for the CSV outputs (default: analytics/outputs)",
)
args = parser.parse_args()

INPUT_PATH = args.input
OUTPUT_DIR = args.output

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


# ============================================================
# 2. LOAD DATA
# ============================================================

print("=" * 60)
print("STUDENT LOAN COMPLAINT ANALYSIS")
print("=" * 60)

df = pd.read_parquet(INPUT_PATH)

print(f"\nTotal records loaded: {len(df):,}")


# ============================================================
# 3. VALIDATE DATA
# ============================================================

required_columns = [
    "complaint_id",
    "date_received",
    "sub_product",
    "issue",
    "company_response_to_consumer",
    "timely_response",
    "days_to_company",
    "year_month",
    "state",
    "submitted_via",
]

missing_columns = [
    column for column in required_columns
    if column not in df.columns
]

if missing_columns:
    raise ValueError(f"Missing columns: {missing_columns}")

if df["complaint_id"].isna().any():
    raise ValueError("Missing complaint IDs detected.")

if df["complaint_id"].duplicated().any():
    raise ValueError("Duplicate complaint IDs detected.")

df["date_received"] = pd.to_datetime(
    df["date_received"], errors="coerce"
)

loan_categories = [
    "Federal student loan servicing",
    "Private student loan",
    "Non-federal student loan",
]

unexpected = sorted(
    set(df["sub_product"].dropna().unique())
    - set(loan_categories)
)

print("\nData validation:")
print(f"Unique complaint IDs: {df['complaint_id'].nunique():,}")
print(f"Unexpected loan categories: {unexpected}")

if df["date_received"].isna().any():
    raise ValueError("Invalid receipt dates detected.")

df["loan_type"] = df["sub_product"].map(loan_type)
df["issue_group"] = df["issue"].map(issue_group)

print("\nLoan type mapping (sub-product -> loan type):")
print(
    df.groupby(["sub_product", "loan_type"], dropna=False)["complaint_id"]
    .nunique()
    .to_string()
)

if not args.full_history:
    before = len(df)
    df = df[df["year_month"] >= COMPARISON_START].copy()
    print(
        f"\nComparison window starts {COMPARISON_START}: "
        f"{before - len(df):,} earlier complaints excluded "
        "(use --full-history to include them)."
    )

print(f"Records analysed: {len(df):,}")


# ============================================================
# 4. QUESTION 1: COMPLAINT TRENDS
# ============================================================

monthly = (
    df.groupby(["year_month", "loan_type"])["complaint_id"]
    .nunique()
    .reset_index(name="complaint_count")
    .sort_values(["year_month", "loan_type"])
)

monthly.to_csv(
    OUTPUT_DIR / "01_monthly_complaints.csv",
    index=False,
)


# ============================================================
# 5. QUESTION 2: ISSUE DISTRIBUTION
# ============================================================

def issue_share(issue_field):
    issues = (
        df.groupby(["loan_type", issue_field])["complaint_id"]
        .nunique()
        .reset_index(name="complaint_count")
    )

    issues["category_total"] = (
        issues.groupby("loan_type")["complaint_count"]
        .transform("sum")
    )

    issues["percentage"] = (
        issues["complaint_count"] / issues["category_total"] * 100
    )

    return issues.sort_values(
        ["loan_type", "complaint_count"],
        ascending=[True, False],
    )


# Issue groups (renamed CFPB labels merged), as in MongoDB and the dashboard.
issue_share("issue_group").to_csv(
    OUTPUT_DIR / "02_issue_distribution.csv",
    index=False,
)

# Original CFPB issue labels, for drill-down.
issue_share("issue").to_csv(
    OUTPUT_DIR / "02b_issue_distribution_detailed.csv",
    index=False,
)


# ============================================================
# 6. QUESTION 3: COMPANY RESPONSE OUTCOMES
# ============================================================

responses = (
    df.assign(
        company_response_to_consumer=df[
            "company_response_to_consumer"
        ].fillna("Missing")
    )
    .groupby(
        ["loan_type", "company_response_to_consumer"]
    )["complaint_id"]
    .nunique()
    .reset_index(name="complaint_count")
)

responses["category_total"] = (
    responses.groupby("loan_type")["complaint_count"]
    .transform("sum")
)

responses["percentage"] = (
    responses["complaint_count"]
    / responses["category_total"] * 100
)

responses.to_csv(
    OUTPUT_DIR / "03_company_responses.csv",
    index=False,
)


# ============================================================
# 7. QUESTION 4: TIMELY RESPONSE
# ============================================================

valid_timely = df[
    df["timely_response"].isin(["Yes", "No"])
].copy()

timely = (
    valid_timely.groupby(
        ["loan_type", "timely_response"]
    )["complaint_id"]
    .nunique()
    .unstack(fill_value=0)
    .reindex(columns=["Yes", "No"], fill_value=0)
)

timely["valid_total"] = timely["Yes"] + timely["No"]

timely["timely_percentage"] = (
    timely["Yes"] / timely["valid_total"] * 100
)

timely = timely.reset_index()

timely.to_csv(
    OUTPUT_DIR / "04_timely_response.csv",
    index=False,
)


# ============================================================
# 8. QUESTION 5: REFERRAL INTERVAL
# ============================================================

valid_intervals = df[
    (df["days_to_company"] >= 0)
    & (df["missing_date_sent_to_company"] == False)
].copy()

intervals = (
    valid_intervals.groupby("loan_type")["days_to_company"]
    .agg(
        valid_records="count",
        mean_days="mean",
        median_days="median",
        minimum_days="min",
        maximum_days="max",
    )
    .reset_index()
)

intervals.to_csv(
    OUTPUT_DIR / "05_referral_intervals.csv",
    index=False,
)


# ============================================================
# 9. SUPPORTING ANALYSIS: STATE AND CHANNEL
# ============================================================

# STATE DISTRIBUTION
# Keep only valid US state and territory codes (same reference list as the
# Spark job and the dashboard). Checking the value itself also catches records
# whose suspicious_reason combines several reasons, such as
# "invalid_state;negative_referral_interval".
STATE_CODES = set(
    "AL AK AZ AR CA CO CT DE FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH "
    "NJ NM NY NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY DC AS GU MP PR VI AA AE AP".split()
)

valid_states = df[df["state"].isin(STATE_CODES)].copy()

missing_state_count = df["state"].isna().sum()
invalid_state_count = len(df) - len(valid_states) - missing_state_count

print(
    f"\nState distribution excludes {missing_state_count:,} complaints "
    f"with no state and {invalid_state_count:,} with an invalid state value."
)

state_distribution = (
    valid_states.groupby(["loan_type", "state"])["complaint_id"]
    .nunique()
    .reset_index(name="complaint_count")
)

state_distribution["category_total"] = (
    state_distribution.groupby("loan_type")["complaint_count"]
    .transform("sum")
)

state_distribution["percentage"] = (
    state_distribution["complaint_count"]
    / state_distribution["category_total"] * 100
)

state_distribution.to_csv(
    OUTPUT_DIR / "06_state_distribution.csv",
    index=False,
)

print("\nGeographic data validation:")
print(
    valid_states.groupby("loan_type")["complaint_id"]
    .nunique()
    .to_string()
)


# SUBMISSION CHANNEL DISTRIBUTION
channels = (
    df.groupby(["loan_type", "submitted_via"])["complaint_id"]
    .nunique()
    .reset_index(name="complaint_count")
)

channels["category_total"] = (
    channels.groupby("loan_type")["complaint_count"]
    .transform("sum")
)

channels["percentage"] = (
    channels["complaint_count"]
    / channels["category_total"] * 100
)

channels.to_csv(
    OUTPUT_DIR / "07_submission_channels.csv",
    index=False,
)


# ============================================================
# 10. FINAL SUMMARY
# ============================================================

summary = (
    df.groupby("loan_type")["complaint_id"]
    .nunique()
    .reset_index(name="distinct_complaints")
)

summary["percentage_of_dataset"] = (
    summary["distinct_complaints"] / df["complaint_id"].nunique() * 100
)

summary.to_csv(
    OUTPUT_DIR / "00_category_summary.csv",
    index=False,
)

print("\nCategory summary:")
print(summary.to_string(index=False))

print("\nTimely response:")
print(timely.to_string(index=False))

print("\nReferral intervals:")
print(intervals.to_string(index=False))

print("\nAnalysis completed successfully.")
print(f"Results saved in: {OUTPUT_DIR}")
