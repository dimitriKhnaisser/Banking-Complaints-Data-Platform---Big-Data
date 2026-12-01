
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st


# ============================================================
# 1. PAGE CONFIGURATION
# ============================================================

st.set_page_config(
    page_title="Student Loan Complaints Dashboard",
    page_icon="📊",
    layout="wide",
)

st.title("Student Loan Complaints Dashboard")

st.markdown(
    """
    **CFPB Student Loan Complaints Analysis**

    Explore complaint trends, issue composition, geographic
    distribution and company response patterns across federal,
    private and non-federal student-loan categories.
    """
)


# ============================================================
# 2. LOAD CURATED DATA
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

INPUT_PATH = (
    PROJECT_ROOT
    / "data"
    / "curated"
    / "cfpb"
    / "curated"
)


@st.cache_data
def load_data():
    df = pd.read_parquet(INPUT_PATH)

    required_columns = [
        "complaint_id",
        "date_received",
        "sub_product",
        "issue",
        "company",
        "company_response_to_consumer",
        "timely_response",
        "state",
        "submitted_via",
        "days_to_company",
        "year_month",
        "suspicious_reason",
        "run_completed_at",
        "ingest_date",
    ]

    missing = [
        column
        for column in required_columns
        if column not in df.columns
    ]

    if missing:
        raise ValueError(
            f"Missing required columns: {missing}"
        )

    df["date_received"] = pd.to_datetime(
        df["date_received"],
        errors="coerce",
    )

    df["days_to_company"] = pd.to_numeric(
        df["days_to_company"],
        errors="coerce",
    )

    df["year_month"] = df["date_received"].dt.to_period(
        "M"
    ).astype(str)

    return df


try:
    df = load_data()

except FileNotFoundError:
    st.error(
        "The curated Parquet dataset was not found. "
        "Run the data pipeline first."
    )
    st.stop()

except Exception as exc:
    st.error(f"Unable to load the curated dataset: {exc}")
    st.stop()


if df.empty:
    st.warning("The dataset contains no complaint records.")
    st.stop()


# ============================================================
# 3. DATA FRESHNESS AND QUALITY
# ============================================================

latest_date = df["date_received"].max()

latest_ingest = df["ingest_date"].dropna().astype(str).max()

invalid_state_count = (
    df["suspicious_reason"]
    .fillna("")
    .eq("invalid_state")
    .sum()
)

negative_interval_count = (
    df["days_to_company"] < 0
).sum()

missing_date_count = (
    df["date_received"].isna().sum()
)

st.subheader("Data freshness and quality")

fresh_col1, fresh_col2, fresh_col3, fresh_col4 = (
    st.columns(4)
)

fresh_col1.metric(
    "Latest complaint date",
    latest_date.strftime("%d %b %Y")
    if pd.notna(latest_date)
    else "Unavailable",
)

fresh_col2.metric(
    "Data ingestion date",
    latest_ingest if pd.notna(latest_ingest)
    else "Unavailable",
)

fresh_col3.metric(
    "Invalid state records",
    f"{invalid_state_count:,}",
)

fresh_col4.metric(
    "Negative referral intervals",
    f"{negative_interval_count:,}",
)

st.caption(
    f"Loaded {len(df):,} complaint records. "
    f"Records with missing receipt dates: {missing_date_count:,}."
)


# ============================================================
# 4. SIDEBAR FILTERS
# ============================================================

st.sidebar.header("Dashboard filters")

valid_dates = df["date_received"].dropna()

if valid_dates.empty:
    st.error("No valid complaint receipt dates are available.")
    st.stop()

min_date = valid_dates.min().date()
max_date = valid_dates.max().date()

selected_dates = st.sidebar.date_input(
    "Complaint receipt period",
    value=(min_date, max_date),
    min_value=min_date,
    max_value=max_date,
)

if isinstance(selected_dates, (tuple, list)):
    if len(selected_dates) == 2:
        start_date, end_date = selected_dates
    elif len(selected_dates) == 1:
        start_date = end_date = selected_dates[0]
    else:
        start_date, end_date = min_date, max_date
else:
    start_date = end_date = selected_dates

if start_date > end_date:
    st.sidebar.error("Start date must not be after end date.")
    st.stop()


def filter_options(column):
    values = (
        df[column]
        .dropna()
        .astype(str)
        .sort_values()
        .unique()
        .tolist()
    )

    return st.sidebar.multiselect(
        column.replace("_", " ").title(),
        options=values,
        default=values,
    )


selected_categories = filter_options("sub_product")
all_states = (
    df["state"]
    .dropna()
    .astype(str)
    .sort_values()
    .unique()
    .tolist()
)

include_missing_state = st.sidebar.checkbox(
    "Include complaints with missing state",
    value=True,
)

selected_states = st.sidebar.multiselect(
    "State",
    options=all_states,
    default=all_states,
)
selected_issues = filter_options("issue")
selected_channels = filter_options("submitted_via")

# Company is optional because there may be many companies.
all_companies = (
    df["company"]
    .dropna()
    .astype(str)
    .sort_values()
    .unique()
    .tolist()
)

selected_companies = st.sidebar.multiselect(
    "Company",
    options=all_companies,
    default=[],
    help="Leave empty to include all companies.",
)


# ============================================================
# 5. APPLY FILTERS
# ============================================================

filtered = df[
    df["date_received"].notna()
    & (
        df["date_received"].dt.date >= start_date
    )
    & (
        df["date_received"].dt.date <= end_date
    )
].copy()

if selected_categories:
    filtered = filtered[
        filtered["sub_product"].isin(selected_categories)
    ]
else:
    filtered = filtered.iloc[0:0]

if selected_states:
    state_mask = filtered["state"].astype(str).isin(
        selected_states
    )
else:
    state_mask = pd.Series(False, index=filtered.index)

if include_missing_state:
    state_mask = state_mask | filtered["state"].isna()

filtered = filtered[state_mask]

if selected_issues:
    filtered = filtered[
        filtered["issue"].astype(str).isin(selected_issues)
    ]
else:
    filtered = filtered.iloc[0:0]

if selected_channels:
    filtered = filtered[
        filtered["submitted_via"].astype(str).isin(
            selected_channels
        )
    ]
else:
    filtered = filtered.iloc[0:0]

if selected_companies:
    filtered = filtered[
        filtered["company"].isin(selected_companies)
    ]


st.sidebar.divider()

if st.sidebar.button("Reset all filters"):
    st.rerun()


# ============================================================
# 6. FILTER SUMMARY
# ============================================================

st.subheader("Selected reporting scope")

st.caption(
    f"Period: {start_date} to {end_date} | "
    f"Loan categories: {len(selected_categories)} | "
    f"States: {len(selected_states)} | "
    f"Issues: {len(selected_issues)} | "
    f"Channels: {len(selected_channels)}"
)

if filtered.empty:
    st.warning(
        "No complaints match the selected filters. "
        "Try expanding the date range or changing a filter."
    )
    st.stop()


# ============================================================
# 7. HEADLINE MEASURES
# ============================================================

total_complaints = len(filtered)

timely_valid = filtered[
    filtered["timely_response"].isin(["Yes", "No"])
]

timely_yes = (
    timely_valid["timely_response"] == "Yes"
).sum()

timely_no = (
    timely_valid["timely_response"] == "No"
).sum()

valid_total = timely_yes + timely_no

timely_percentage = (
    timely_yes / valid_total * 100
    if valid_total > 0
    else 0
)

st.subheader("Complaint overview")

metric1, metric2, metric3, metric4 = st.columns(4)

metric1.metric(
    "Total complaints",
    f"{total_complaints:,}",
)

metric2.metric(
    "Timely responses",
    f"{timely_yes:,}",
)

metric3.metric(
    "Untimely responses",
    f"{timely_no:,}",
)

metric4.metric(
    "Timely response rate",
    f"{timely_percentage:.2f}%"
    if valid_total > 0
    else "N/A",
)

st.caption(
    f"Timeliness denominator: {valid_total:,} valid Yes/No responses "
    f"out of {total_complaints:,} filtered complaints."
)


# ============================================================
# 8. MONTHLY COMPLAINT TRENDS
# ============================================================

st.divider()

st.header("1. How do complaint volumes change over time?")

monthly = (
    filtered
    .groupby(
        ["year_month", "sub_product"],
        as_index=False,
    )
    .agg(complaint_count=("complaint_id", "nunique"))
)

monthly["month"] = pd.to_datetime(
    monthly["year_month"],
    format="%Y-%m",
)

monthly_chart = px.line(
    monthly.sort_values("month"),
    x="month",
    y="complaint_count",
    color="sub_product",
    markers=True,
    title="Monthly Student Loan Complaints",
    labels={
        "month": "Month",
        "complaint_count": "Complaint count",
        "sub_product": "Loan category",
    },
)

monthly_chart.update_layout(
    hovermode="x unified",
    legend_title_text="Loan category",
)

st.plotly_chart(
    monthly_chart,
    use_container_width=True,
)

st.caption(
    "Monthly counts are based on complaint receipt dates. "
    "Categories may have different historical coverage. "
    "The latest month may be incomplete."
)


# ============================================================
# 9. ISSUE COMPOSITION
# ============================================================

st.divider()

st.header("2. What issues are consumers reporting?")

issue_data = (
    filtered
    .groupby(
        ["sub_product", "issue"],
        dropna=False,
        as_index=False,
    )
    .agg(complaint_count=("complaint_id", "nunique"))
)

issue_data["issue"] = (
    issue_data["issue"]
    .fillna("Missing issue")
)

issue_chart = px.bar(
    issue_data.sort_values(
        "complaint_count",
        ascending=True,
    ),
    x="complaint_count",
    y="issue",
    color="sub_product",
    orientation="h",
    barmode="group",
    title="Complaint Issues by Loan Category",
    labels={
        "complaint_count": "Complaint count",
        "issue": "Issue",
        "sub_product": "Loan category",
    },
)

st.plotly_chart(
    issue_chart,
    use_container_width=True,
)

st.caption(
    "Issue counts are based on distinct complaint IDs "
    "within the selected filters."
)


# ============================================================
# 10. GEOGRAPHIC COMPARISON
# ============================================================

st.divider()

st.header("3. Where are complaints being submitted?")

geographic = filtered[
    filtered["state"].notna()
    & (
        filtered["suspicious_reason"]
        .fillna("")
        != "invalid_state"
    )
].copy()

if geographic.empty:
    st.info("No valid state records are available for this selection.")
else:
    state_data = (
        geographic
        .groupby(
            ["sub_product", "state"],
            as_index=False,
        )
        .agg(complaint_count=("complaint_id", "nunique"))
    )

    top_states = (
        state_data
        .groupby("state")["complaint_count"]
        .sum()
        .nlargest(15)
        .index
    )

    state_data = state_data[
        state_data["state"].isin(top_states)
    ]

    state_chart = px.bar(
        state_data,
        x="state",
        y="complaint_count",
        color="sub_product",
        barmode="group",
        title="Top 15 States by Complaint Volume",
        labels={
            "state": "State",
            "complaint_count": "Complaint count",
            "sub_product": "Loan category",
        },
    )

    st.plotly_chart(
        state_chart,
        use_container_width=True,
    )

    st.caption(
        "Invalid and missing state values are excluded. "
        "The chart shows the 15 states with the highest "
        "combined complaint counts in the current selection."
    )


# ============================================================
# 11. COMPANY RESPONSE COMPARISON
# ============================================================

st.divider()

st.header("4. How are companies responding to complaints?")

response_data = (
    filtered
    .groupby(
        [
            "sub_product",
            "company_response_to_consumer",
        ],
        dropna=False,
        as_index=False,
    )
    .agg(complaint_count=("complaint_id", "nunique"))
)

response_data["company_response_to_consumer"] = (
    response_data["company_response_to_consumer"]
    .fillna("Missing response")
)

response_chart = px.bar(
    response_data,
    x="sub_product",
    y="complaint_count",
    color="company_response_to_consumer",
    barmode="stack",
    title="Company Response Categories by Loan Type",
    labels={
        "sub_product": "Loan category",
        "complaint_count": "Complaint count",
        "company_response_to_consumer": "Company response",
    },
)

st.plotly_chart(
    response_chart,
    use_container_width=True,
)

st.caption(
    "Response classifications describe recorded company responses. "
    "They do not independently establish consumer satisfaction "
    "or whether an issue was resolved."
)


# ============================================================
# 12. TIMELY RESPONSE COMPARISON
# ============================================================

st.divider()

st.header("5. How does timely response compare across categories?")

timely_data = (
    filtered[
        filtered["timely_response"].isin(["Yes", "No"])
    ]
    .groupby(
        ["sub_product", "timely_response"],
        as_index=False,
    )
    .agg(complaint_count=("complaint_id", "nunique"))
)

if timely_data.empty:
    st.info("No valid Yes/No response records are available.")
else:
    timely_summary = (
        timely_data
        .pivot(
            index="sub_product",
            columns="timely_response",
            values="complaint_count",
        )
        .fillna(0)
        .reset_index()
    )

    for column in ["Yes", "No"]:
        if column not in timely_summary.columns:
            timely_summary[column] = 0

    timely_summary["valid_total"] = (
        timely_summary["Yes"] + timely_summary["No"]
    )

    timely_summary["timely_percentage"] = (
        timely_summary["Yes"]
        / timely_summary["valid_total"]
        * 100
    )

    timely_chart = px.bar(
        timely_summary.sort_values("timely_percentage"),
        x="sub_product",
        y="timely_percentage",
        color="sub_product",
        text="timely_percentage",
        hover_data={
            "Yes": True,
            "No": True,
            "valid_total": True,
            "timely_percentage": ":.2f",
        },
        title="Timely Response Percentage by Loan Category",
        labels={
            "sub_product": "Loan category",
            "timely_percentage": "Timely response (%)",
        },
    )

    timely_chart.update_traces(
        texttemplate="%{text:.2f}%",
        textposition="outside",
    )

    timely_chart.update_layout(
        yaxis_title="Timely response (%)",
        xaxis_title="Loan category",
        yaxis_range=[0, 105],
        showlegend=False,
    )

    st.plotly_chart(
        timely_chart,
        use_container_width=True,
    )

    display_timely = timely_summary[
        [
            "sub_product",
            "Yes",
            "No",
            "valid_total",
            "timely_percentage",
        ]
    ].copy()

    display_timely["timely_percentage"] = (
        display_timely["timely_percentage"].round(2)
    )

    display_timely = display_timely.rename(
        columns={
            "sub_product": "Loan category",
            "Yes": "Timely (Yes)",
            "No": "Untimely (No)",
            "valid_total": "Valid total",
            "timely_percentage": "Timely percentage (%)",
        }
    )

    st.dataframe(
        display_timely,
        use_container_width=True,
        hide_index=True,
    )


# ============================================================
# 13. SUBMISSION CHANNELS
# ============================================================

st.divider()

st.subheader("Complaint submission channels")

channel_data = (
    filtered
    .groupby(
        ["sub_product", "submitted_via"],
        dropna=False,
        as_index=False,
    )
    .agg(complaint_count=("complaint_id", "nunique"))
)

channel_data["submitted_via"] = (
    channel_data["submitted_via"]
    .fillna("Missing channel")
)

channel_chart = px.bar(
    channel_data,
    x="sub_product",
    y="complaint_count",
    color="submitted_via",
    barmode="stack",
    title="Complaints by Submission Channel",
    labels={
        "sub_product": "Loan category",
        "complaint_count": "Complaint count",
        "submitted_via": "Submission channel",
    },
)

st.plotly_chart(
    channel_chart,
    use_container_width=True,
)


# ============================================================
# 14. INTERPRETATION AND LIMITATIONS
# ============================================================

st.divider()

st.header("Interpretation and limitations")

st.markdown(
    """
    - Complaint counts describe records in the CFPB dataset;
      they are not complaint rates among all borrowers.
    - Federal, private and non-federal categories have different
      historical coverage.
    - The latest reporting month may be incomplete.
    - Timely response is not a measure of consumer satisfaction.
    - Company response classifications do not independently
      establish whether a consumer's issue was resolved.
    - Receipt-to-company referral intervals are not resolution times.
    - Invalid and missing state values are excluded from the
      geographic comparison.
    - Non-federal student loans are kept separate from private
      student loans.
    """
)

st.caption(
    "Source: CFPB Consumer Complaint Database. "
    "Dashboard calculations use the validated curated Parquet dataset."
)
