
from pathlib import Path

import pandas as pd


# ============================================================
# 1. PROJECT PATHS AND SETTINGS
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

INPUT_PATH = PROJECT_ROOT / "data" / "curated" / "cfpb" / "curated"
OUTPUT_DIR = PROJECT_ROOT / "analytics" / "outputs"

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


# ============================================================
# 4. QUESTION 1: COMPLAINT TRENDS
# ============================================================

monthly = (
    df.groupby(["year_month", "sub_product"])["complaint_id"]
    .nunique()
    .reset_index(name="complaint_count")
    .sort_values(["year_month", "sub_product"])
)

monthly.to_csv(
    OUTPUT_DIR / "01_monthly_complaints.csv",
    index=False,
)


# ============================================================
# 5. QUESTION 2: ISSUE DISTRIBUTION
# ============================================================

issues = (
    df.groupby(["sub_product", "issue"])["complaint_id"]
    .nunique()
    .reset_index(name="complaint_count")
)

issues["category_total"] = (
    issues.groupby("sub_product")["complaint_count"]
    .transform("sum")
)

issues["percentage"] = (
    issues["complaint_count"] / issues["category_total"] * 100
)

issues = issues.sort_values(
    ["sub_product", "complaint_count"],
    ascending=[True, False],
)

issues.to_csv(
    OUTPUT_DIR / "02_issue_distribution.csv",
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
        ["sub_product", "company_response_to_consumer"]
    )["complaint_id"]
    .nunique()
    .reset_index(name="complaint_count")
)

responses["category_total"] = (
    responses.groupby("sub_product")["complaint_count"]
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
        ["sub_product", "timely_response"]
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
    valid_intervals.groupby("sub_product")["days_to_company"]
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


# ============================================================
# 9. SUPPORTING ANALYSIS: STATE AND CHANNEL
# ============================================================

# STATE DISTRIBUTION
# Exclude missing and invalid state values.
valid_states = df[
    df["state"].notna()
    & (df["suspicious_reason"] != "invalid_state")
].copy()

state_distribution = (
    valid_states.groupby(["sub_product", "state"])["complaint_id"]
    .nunique()
    .reset_index(name="complaint_count")
)

state_distribution["category_total"] = (
    state_distribution.groupby("sub_product")["complaint_count"]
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
    valid_states.groupby("sub_product")["complaint_id"]
    .nunique()
    .to_string()
)


# SUBMISSION CHANNEL DISTRIBUTION
channels = (
    df.groupby(["sub_product", "submitted_via"])["complaint_id"]
    .nunique()
    .reset_index(name="complaint_count")
)

channels["category_total"] = (
    channels.groupby("sub_product")["complaint_count"]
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
    df.groupby("sub_product")["complaint_id"]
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
