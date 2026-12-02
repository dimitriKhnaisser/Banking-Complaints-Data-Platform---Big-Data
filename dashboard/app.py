
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st
from pymongo.errors import PyMongoError

# The dashboard reads the MongoDB serving layer built in Part 3 and reuses its
# aggregation queries, so the dashboard and the database report the same numbers.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from database.config import COMPLAINTS, STATS, get_client, get_db  # noqa: E402
from database.queries import COMPARISON_START, freshness, run_query  # noqa: E402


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
    distribution and company response patterns for federal and
    private student loans. Data is served from MongoDB.
    """
)

# Valid state and territory codes (same reference list as the Spark job).
STATE_CODES = set(
    "AL AK AZ AR CA CO CT DE FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH "
    "NJ NM NY NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY DC AS GU MP PR VI AA AE AP".split()
)
MISSING = "Missing"


# ============================================================
# 2. MONGODB CONNECTION
# ============================================================

@st.cache_resource
def get_mongo_client():
    return get_client(timeout_ms=3000)


def database():
    return get_db(client=get_mongo_client())


@st.cache_data(ttl=300, show_spinner=False)
def query(name, filters):
    """Run one Part 3 aggregation query; ``filters`` is a hashable tuple of (name, value)."""
    kwargs = {key: list(value) if isinstance(value, tuple) else value for key, value in filters}
    return pd.DataFrame(run_query(database(), name, **kwargs))


@st.cache_data(ttl=300, show_spinner=False)
def load_freshness():
    return freshness(database())


@st.cache_data(ttl=300, show_spinner=False)
def filter_values(field, collection=STATS):
    values = database()[collection].distinct(field)
    return sorted(str(value) if value is not None else MISSING for value in set(values))


try:
    database().client.admin.command("ping")
    fresh = load_freshness()
except PyMongoError as exc:
    st.error(
        "The MongoDB serving database is unavailable. Start it with "
        "`docker compose up -d mongodb` and load the data with "
        "`python -m database.load`, then refresh this page."
    )
    st.caption(f"Connection error: {exc.__class__.__name__}")
    st.stop()

if not fresh["complaints_loaded"] or fresh["latest_date_received"] is None:
    st.warning(
        "MongoDB contains no complaint records. "
        "Run `python -m database.load` to load the curated data."
    )
    st.stop()


# ============================================================
# 3. DATA FRESHNESS AND QUALITY
# ============================================================

def fmt_date(value, pattern="%d %b %Y"):
    if value is None:
        return "Unavailable"
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    return value.strftime(pattern)


latest_date = fresh["latest_date_received"]
first_date = fresh["first_date_received"]
refresh = fresh["serving_refresh_utc"]

st.subheader("Data freshness and quality")

fresh_col1, fresh_col2, fresh_col3, fresh_col4 = st.columns(4)

fresh_col1.metric("Latest complaint date", fmt_date(latest_date))
fresh_col2.metric(
    "Database last refreshed (UTC)",
    fmt_date(refresh, "%d %b %Y %H:%M"),
)
fresh_col3.metric(
    "Days since latest complaint",
    f"{(datetime.now(timezone.utc) - latest_date).days:,}",
)
fresh_col4.metric(
    "Pipeline quality status",
    (fresh["spark_quality_status"] or "unknown").title(),
)

warnings = fresh.get("spark_warnings") or []
st.caption(
    f"{fresh['complaints_loaded']:,} complaints loaded, received "
    f"{fmt_date(first_date)} to {fmt_date(latest_date)}. "
    f"Last raw ingestion: {fmt_date(fresh.get('latest_successful_ingestion_utc'), '%d %b %Y %H:%M')}. "
    + (f"Quality warnings: {', '.join(warnings)}." if warnings else "No quality warnings.")
)

completeness = fresh.get("field_completeness") or {}
if completeness:
    with st.expander("Field completeness (from the Spark quality report)"):
        st.dataframe(
            pd.DataFrame(
                [
                    {
                        "Field": name,
                        "Present": values["present"],
                        "Missing": values["missing"],
                        "Completeness (%)": round(values["completeness"] * 100, 2),
                    }
                    for name, values in completeness.items()
                ]
            ),
            use_container_width=True,
            hide_index=True,
        )


# ============================================================
# 4. SIDEBAR FILTERS
# ============================================================

st.sidebar.header("Dashboard filters")

months = pd.period_range(first_date.strftime("%Y-%m"), latest_date.strftime("%Y-%m"), freq="M")
months = [str(month) for month in months]

full_history = st.sidebar.checkbox(
    f"Include complaints before {COMPARISON_START}",
    value=False,
    help="CFPB published no federal student-loan complaints before February 2016, "
         "so federal vs private comparisons start then by default.",
)
default_start = months[0] if full_history or COMPARISON_START not in months else COMPARISON_START

date_from, date_to = st.sidebar.select_slider(
    "Complaint receipt period (months)",
    options=months,
    value=(default_start, months[-1]),
)


def multiselect(label, field, collection=STATS, help_text="Leave empty to include all."):
    return st.sidebar.multiselect(
        label,
        options=filter_values(field, collection),
        default=[],
        help=help_text,
        key=f"filter_{field}",
    )


selected_loan_types = multiselect("Loan type", "loan_type")
selected_states = multiselect("State", "state")
selected_issue_groups = multiselect("Issue group", "issue_group")
selected_channels = multiselect("Submission channel", "submitted_via")
selected_companies = multiselect("Company", "company", collection=COMPLAINTS)

st.sidebar.divider()


def reset_filters():
    for key in list(st.session_state):
        if key.startswith("filter_"):
            st.session_state[key] = []


st.sidebar.button("Reset all filters", on_click=reset_filters)

filters = (
    ("date_from", date_from),
    ("date_to", date_to),
    ("loan_types", tuple(selected_loan_types)),
    ("states", tuple(selected_states)),
    ("issue_groups", tuple(selected_issue_groups)),
    ("channels", tuple(selected_channels)),
    ("companies", tuple(selected_companies)),
)


# ============================================================
# 5. FILTER SUMMARY
# ============================================================

def describe(values):
    return "all" if not values else f"{len(values)} selected"


st.subheader("Selected reporting scope")

st.caption(
    f"Period: {date_from} to {date_to} | "
    f"Loan types: {describe(selected_loan_types)} | "
    f"States: {describe(selected_states)} | "
    f"Issue groups: {describe(selected_issue_groups)} | "
    f"Channels: {describe(selected_channels)} | "
    f"Companies: {describe(selected_companies)}"
)

try:
    timely = query("q4_timely_rate_by_loan_type", filters)
except PyMongoError:
    st.error("The database stopped responding. Refresh the page to try again.")
    st.stop()

if timely.empty:
    st.warning(
        "No complaints match the selected filters. "
        "Try expanding the date range or clearing a filter."
    )
    st.stop()


# ============================================================
# 6. HEADLINE MEASURES
# ============================================================

total_complaints = int(timely["complaints"].sum())
timely_yes = int(timely["timely_yes"].sum())
timely_no = int(timely["timely_no"].sum())
valid_total = timely_yes + timely_no

st.subheader("Complaint overview")

metric1, metric2, metric3, metric4 = st.columns(4)

metric1.metric("Total complaints", f"{total_complaints:,}")
metric2.metric("Timely responses", f"{timely_yes:,}")
metric3.metric("Untimely responses", f"{timely_no:,}")
metric4.metric(
    "Timely response rate",
    f"{timely_yes / valid_total * 100:.2f}%" if valid_total else "N/A",
)

st.caption(
    "Total complaints = distinct Complaint IDs published by the CFPB in the selected scope. "
    f"Timely response rate = Yes / (Yes + No); denominator: {valid_total:,} "
    f"valid Yes/No responses out of {total_complaints:,} complaints."
)


# ============================================================
# 7. MONTHLY AND YEARLY COMPLAINT TRENDS
# ============================================================

st.divider()

st.header("1. How do complaint volumes change over time?")

monthly = query("q1_monthly_volume_by_loan_type", filters)

monthly["month"] = pd.to_datetime(monthly["year_month"], format="%Y-%m")
monthly["Period"] = monthly["partial"].map({True: "Incomplete month", False: "Complete month"})

monthly_chart = px.line(
    monthly.sort_values("month"),
    x="month",
    y="complaints",
    color="loan_type",
    symbol="Period",
    markers=True,
    title="Monthly Student Loan Complaints",
    labels={
        "month": "Month",
        "complaints": "Complaint count",
        "loan_type": "Loan type",
    },
)

monthly_chart.update_layout(hovermode="x unified", legend_title_text="")

st.plotly_chart(monthly_chart, use_container_width=True)

st.caption(
    "Monthly counts are based on complaint receipt dates. "
    "Months that the data does not fully cover are marked as incomplete."
)

yearly = query("q1b_yearly_volume_by_loan_type", filters)

if not yearly.empty:
    yearly_table = yearly.assign(
        change=lambda frame: (
            pd.to_numeric(frame["change_from_previous_year"], errors="coerce") * 100
        ).round(1),
        partial=lambda frame: frame["partial"].map({True: "Yes", False: "No"}),
    )[["year", "loan_type", "complaints", "change", "partial"]].rename(
        columns={
            "year": "Year",
            "loan_type": "Loan type",
            "complaints": "Complaints",
            "change": "Change from previous year (%)",
            "partial": "Incomplete year",
        }
    )
    with st.expander("Year-on-year change"):
        st.dataframe(yearly_table, use_container_width=True, hide_index=True)
        st.caption(
            "Year-on-year change is only shown when both years are complete "
            "within the data and the selected period."
        )


# ============================================================
# 8. ISSUE COMPOSITION
# ============================================================

st.divider()

st.header("2. What issues are consumers reporting?")

detailed = st.toggle(
    "Show original CFPB issue labels",
    value=False,
    help="Issue groups merge labels that CFPB renamed over time; "
         "turn this on to see the original labels.",
)

issue_data = query(
    "q2b_detailed_issue_mix_by_loan_type" if detailed else "q2_issue_group_mix_by_loan_type",
    filters,
)
issue_field = "issue" if detailed else "issue_group"
issue_data["share_pct"] = issue_data["share"] * 100

issue_chart = px.bar(
    issue_data.sort_values("complaints", ascending=True),
    x="share_pct",
    y=issue_field,
    color="loan_type",
    orientation="h",
    barmode="group",
    hover_data={"complaints": True, "share_pct": ":.1f"},
    title="Issue Share Within Each Loan Type",
    labels={
        "share_pct": "Share of the loan type's complaints (%)",
        issue_field: "Issue" if detailed else "Issue group",
        "loan_type": "Loan type",
        "complaints": "Complaint count",
    },
)

st.plotly_chart(issue_chart, use_container_width=True)

st.caption(
    "Bars show percentages within each loan type, so loan types of different sizes "
    "can be compared; hover for counts."
)


# ============================================================
# 9. GEOGRAPHIC COMPARISON
# ============================================================

st.divider()

st.header("3. Where are complaints being submitted?")

state_data = query("q5_state_distribution_by_loan_type", filters)
valid_state = state_data["state"].isin(STATE_CODES)
missing_state = int(state_data.loc[state_data["state"] == MISSING, "complaints"].sum())
invalid_state = int(state_data.loc[~valid_state & (state_data["state"] != MISSING), "complaints"].sum())
geographic = state_data[valid_state]

if geographic.empty:
    st.info("No valid state records are available for this selection.")
else:
    top_states = geographic.groupby("state")["complaints"].sum().nlargest(15).index

    state_chart = px.bar(
        geographic[geographic["state"].isin(top_states)],
        x="state",
        y="complaints",
        color="loan_type",
        barmode="group",
        category_orders={"state": list(top_states)},
        title="Top 15 States by Complaint Volume",
        labels={
            "state": "State",
            "complaints": "Complaint count",
            "loan_type": "Loan type",
        },
    )

    st.plotly_chart(state_chart, use_container_width=True)

st.caption(
    f"Excluded from the chart: {missing_state:,} complaints with no state and "
    f"{invalid_state:,} with a value that is not a US state or territory code. "
    "Counts are not adjusted for population or number of borrowers."
)


# ============================================================
# 10. COMPANY RESPONSE COMPARISON
# ============================================================

st.divider()

st.header("4. How are companies responding to complaints?")

response_data = query("q3_response_mix_by_loan_type", filters)
response_data["share_pct"] = response_data["share"] * 100

response_chart = px.bar(
    response_data,
    x="loan_type",
    y="share_pct",
    color="company_response_to_consumer",
    barmode="stack",
    hover_data={"complaints": True, "share_pct": ":.1f"},
    title="Company Response Categories by Loan Type",
    labels={
        "loan_type": "Loan type",
        "share_pct": "Share of complaints (%)",
        "company_response_to_consumer": "Company response",
        "complaints": "Complaint count",
    },
)

st.plotly_chart(response_chart, use_container_width=True)

st.caption(
    "Response classifications describe recorded company responses. "
    "They do not independently establish consumer satisfaction "
    "or whether an issue was resolved."
)


# ============================================================
# 11. TIMELY RESPONSE COMPARISON
# ============================================================

st.divider()

st.header("5. How does timely response compare across loan types?")

timely["timely_percentage"] = timely["timely_rate"] * 100

timely_chart = px.bar(
    timely.sort_values("timely_percentage"),
    x="loan_type",
    y="timely_percentage",
    color="loan_type",
    text="timely_percentage",
    hover_data={"timely_yes": True, "timely_no": True, "timely_percentage": ":.2f"},
    title="Timely Response Percentage by Loan Type",
    labels={
        "loan_type": "Loan type",
        "timely_percentage": "Timely response (%)",
        "timely_yes": "Timely (Yes)",
        "timely_no": "Untimely (No)",
    },
)

timely_chart.update_traces(texttemplate="%{text:.2f}%", textposition="outside")
timely_chart.update_layout(yaxis_range=[0, 105], showlegend=False)

st.plotly_chart(timely_chart, use_container_width=True)

st.dataframe(
    timely[["loan_type", "timely_yes", "timely_no", "excluded_other_or_missing", "timely_percentage"]]
    .round({"timely_percentage": 2})
    .rename(
        columns={
            "loan_type": "Loan type",
            "timely_yes": "Timely (Yes)",
            "timely_no": "Untimely (No)",
            "excluded_other_or_missing": "Other or missing",
            "timely_percentage": "Timely percentage (%)",
        }
    ),
    use_container_width=True,
    hide_index=True,
)


# ============================================================
# 12. PROCESSING LAG (RECEIPT TO REFERRAL)
# ============================================================

st.divider()

st.header("6. How long does CFPB take to send complaints to companies?")

interval = query("q7_referral_interval_by_loan_type", filters)

if interval.empty:
    st.info("No referral intervals are available for this selection.")
else:
    st.dataframe(
        interval.assign(same_day_share=interval["same_day_share"] * 100)[
            [
                "loan_type",
                "valid_intervals",
                "avg_days",
                "median_days",
                "p90_days",
                "same_day_share",
                "negative_intervals",
                "missing_intervals",
            ]
        ]
        .round({"same_day_share": 1})
        .rename(
            columns={
                "loan_type": "Loan type",
                "valid_intervals": "Valid intervals",
                "avg_days": "Average days",
                "median_days": "Median days",
                "p90_days": "90th percentile days",
                "same_day_share": "Sent the same day (%)",
                "negative_intervals": "Negative (excluded)",
                "missing_intervals": "Missing (excluded)",
            }
        ),
        use_container_width=True,
        hide_index=True,
    )

st.caption(
    "Days from the CFPB receiving a complaint to sending it to the company. "
    "This is not the time the company took to resolve the complaint."
)


# ============================================================
# 13. SUBMISSION CHANNELS
# ============================================================

st.divider()

st.subheader("Complaint submission channels")

channel_data = query("q6_channel_mix_by_loan_type", filters)
channel_data["share_pct"] = channel_data["share"] * 100

channel_chart = px.bar(
    channel_data,
    x="loan_type",
    y="share_pct",
    color="submitted_via",
    barmode="stack",
    hover_data={"complaints": True, "share_pct": ":.1f"},
    title="Complaints by Submission Channel",
    labels={
        "loan_type": "Loan type",
        "share_pct": "Share of complaints (%)",
        "submitted_via": "Submission channel",
        "complaints": "Complaint count",
    },
)

st.plotly_chart(channel_chart, use_container_width=True)


# ============================================================
# 14. COMPANIES
# ============================================================

st.divider()

st.subheader("Companies with the most published complaints")

companies = query("q8_companies_by_volume", filters)

if not companies.empty:
    st.dataframe(
        companies.assign(timely_rate=companies["timely_rate"] * 100)[
            ["company", "complaints", "federal", "private", "timely_rate", "avg_days_to_company"]
        ]
        .round({"timely_rate": 2})
        .rename(
            columns={
                "company": "Company",
                "complaints": "Complaints",
                "federal": "Federal",
                "private": "Private",
                "timely_rate": "Timely response (%)",
                "avg_days_to_company": "Average days to company",
            }
        ),
        use_container_width=True,
        hide_index=True,
    )

st.caption(
    "This is not a quality ranking: companies that service more loans "
    "receive more complaints. No market-share denominator is available."
)


# ============================================================
# 15. INTERPRETATION AND LIMITATIONS
# ============================================================

st.divider()

st.header("Interpretation and limitations")

st.markdown(
    """
    - Complaint counts describe records in the CFPB dataset;
      they are not complaint rates among all borrowers.
    - Federal comparisons start in February 2016 by default because
      CFPB published no federal student-loan complaints before then.
    - "Private" includes the older CFPB label "Non-federal student loan".
    - The latest reporting month may be incomplete.
    - Timely response is not a measure of consumer satisfaction.
    - Company response classifications do not independently
      establish whether a consumer's issue was resolved.
    - Receipt-to-company referral intervals are not resolution times.
    - Missing and invalid state values are excluded from the
      geographic comparison and counted under the chart.
    """
)

st.caption(
    "Source: CFPB Consumer Complaint Database. "
    "Dashboard calculations use the MongoDB serving layer."
)
