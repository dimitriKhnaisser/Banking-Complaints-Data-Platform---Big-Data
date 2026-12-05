"""Demo page for Parts 1 to 4. It reads MinIO, MongoDB and the analysis tables directly, so it always shows the latest runs."""
import json
import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from database.config import COMPLAINTS, STATS, get_client, get_db, get_s3_client, s3_bucket  # noqa: E402

st.set_page_config(page_title="Platform demo", layout="wide")
st.title("Platform demo: from raw data to dashboard")
st.caption("One tab per part of the platform. After you run one of the commands below, click Refresh to see "
           "the new run.")
if st.button("Refresh"):
    st.cache_data.clear()

FEDERAL, PRIVATE = "#1f5fa8", "#e07a3f"
ANALYTICS = PROJECT_ROOT / "analytics" / "outputs"


# ---------- reading MinIO and MongoDB ----------
@st.cache_resource
def s3():
    return get_s3_client(), s3_bucket()


@st.cache_resource
def db():
    return get_db(client=get_client())


@st.cache_data(ttl=60, show_spinner=False)
def list_keys(prefix):
    client, bucket = s3()
    keys = []
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        keys += [{"key": o["Key"], "size_bytes": o["Size"], "modified": o["LastModified"]}
                 for o in page.get("Contents", [])]
    return keys


@st.cache_data(ttl=60, show_spinner=False)
def read_json(key):
    client, bucket = s3()
    return json.loads(client.get_object(Bucket=bucket, Key=key)["Body"].read())


def size(n):
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:,.1f} {unit}"
        n /= 1024
    return f"{n:,.1f} TB"


part1, part2, part3, part4 = st.tabs(["Part 1 - Acquisition", "Part 2 - Spark processing",
                                      "Part 3 - MongoDB", "Part 4 - Analytics"])

# ---------- Part 1 ----------
with part1:
    st.subheader("Raw layer in MinIO (bucket: raw)")
    try:
        full = list_keys("cfpb/full_load/")
        api = list_keys("cfpb/api/")
    except Exception as exc:  # noqa: BLE001
        st.error(f"MinIO is not reachable: {exc}")
        full, api = [], []

    if full:
        st.markdown("**1. Historical load** - the original file, kept unchanged, with its manifest")
        st.dataframe(pd.DataFrame([{"object": k["key"], "size": size(k["size_bytes"])} for k in full]),
                     hide_index=True, use_container_width=True)
        manifests = [k["key"] for k in full if k["key"].endswith("manifest.json")]
        if manifests:
            m = read_json(sorted(manifests)[-1])
            c = st.columns(4)
            c[0].metric("Records in the file", f"{m.get('record_count', 0):,}")
            c[1].metric("CSV size", size(m.get("csv_size_bytes", 0)))
            c[2].metric("Download retries", m.get("download_retry_count", 0))
            c[3].metric("Outcome", m.get("outcome", "-"))
            st.caption(f"Source: {m.get('source_url')}  |  CSV SHA-256: {m.get('csv_sha256', '')[:16]}...")
            with st.expander("Full manifest"):
                st.json(m)

    runs = sorted({k["key"].rsplit("/", 1)[0] for k in api if "/run_id=" in k["key"]})
    if runs:
        st.markdown("**2. Incremental API runs** - one folder per run, never overwritten")
        rows = []
        for run in runs:
            key = f"{run}/manifest.json"
            if any(k["key"] == key for k in api):
                m = read_json(key)
                rows.append({"run_id": m.get("run_id"), "started (UTC)": m.get("started_at_utc", "")[:19],
                             "window": f"{m.get('requested_date_min')} to {m.get('requested_date_max_inclusive')}",
                             "pages": m.get("page_count"), "records": m.get("record_count"),
                             "outcome": m.get("outcome")})
        runs_df = pd.DataFrame(rows).sort_values("started (UTC)", ascending=False)
        st.dataframe(runs_df, hide_index=True, use_container_width=True)
        st.caption("All products are collected. The filter to student loans happens in Spark (Part 2).")

    if any(k["key"] == "cfpb/api/high_water_mark.json" for k in api):
        st.markdown("**3. High-water mark** - where the next scheduled run starts")
        hwm = read_json("cfpb/api/high_water_mark.json")
        c = st.columns(3)
        c[0].metric("High-water mark", hwm.get("high_water_mark", "-"))
        c[1].metric("Overlap (days)", hwm.get("overlap_days", "-"))
        c[2].metric("Last successful run", str(hwm.get("last_successful_run_id", "-")).split("-")[0])
    st.info("Run one collection now (the same code the scheduler runs every 24 hours):  \n"
            "`docker compose --profile scheduler run --rm scheduler python -m ingestion.scheduler --once`")

# ---------- Part 2 ----------
with part2:
    st.subheader("Spark processing and quality checks")
    try:
        reports = sorted(k["key"] for k in list_keys("cfpb/processing/") if k["key"].endswith("quality_report.json"))
    except Exception as exc:  # noqa: BLE001
        st.error(f"MinIO is not reachable: {exc}")
        reports = []
    if reports:
        q = read_json(reports[-1])
        st.caption(f"Latest published run: {reports[-1].split('/')[2]}  |  generated {q.get('generated_at_utc', '')[:19]} UTC")
        funnel = pd.DataFrame({
            "step": ["Records read", "Student-loan complaints", "After removing duplicates"],
            "count": [q["input_count"], q["eligible_before_deduplication_count"], q["retained_count"]]})
        c = st.columns(5)
        c[0].metric("Records read", f"{q['input_count']:,}")
        c[1].metric("Other products (filtered)", f"{q['filtered_out_count']:,}")
        c[2].metric("Rejected (invalid)", f"{q['rejected_count']:,}")
        c[3].metric("Duplicates removed", f"{q['duplicate_complaint_id_count']:,}")
        c[4].metric("Kept", f"{q['retained_count']:,}")
        fig = px.funnel(funnel, x="count", y="step", log_x=True)
        fig.update_traces(marker_color=FEDERAL, texttemplate="%{x:,}")
        fig.update_layout(height=260, margin=dict(l=10, r=10, t=10, b=10))
        st.plotly_chart(fig, use_container_width=True)
        rec = q.get("reconciliation", {})
        ok = rec.get("matches")
        (st.success if ok else st.error)(
            f"Reconciliation: {rec.get('accounted_for_count', 0):,} of {rec.get('expected_input_count', 0):,} "
            f"input records accounted for - {'matches' if ok else 'does NOT match'}. "
            f"Complaint IDs unique after deduplication: {q.get('retained_ids_unique')}.")
        comp = q.get("field_completeness", {})
        if comp:
            cdf = pd.DataFrame([{"field": f, "completeness %": round(v.get("completeness", 0) * 100, 1)}
                                for f, v in comp.items()]).sort_values("completeness %")
            st.markdown("**Field completeness** (fields the CFPB no longer publishes are at 0%)")
            st.dataframe(cdf, hide_index=True, use_container_width=True, height=250)
        with st.expander("Full quality report"):
            st.json(q)
    st.info("Small test run with four records, one invalid and one duplicate (it does not touch the real data):  \n"
            "`docker compose --profile processing run --rm -v \"${PWD}/tests/fixtures:/fixtures:ro\" processing "
            "--historical /fixtures/demo_historical.txt --api /fixtures/sample_api_response.json "
            "--output data/curated/feature-demo`")

# ---------- Part 3 ----------
with part3:
    st.subheader("MongoDB serving layer")
    try:
        database = db()
        c = st.columns(3)
        c[0].metric("complaints", f"{database[COMPLAINTS].count_documents({}):,}")
        c[1].metric(STATS, f"{database[STATS].count_documents({}):,}")
        c[2].metric("load_runs", f"{database['load_runs'].count_documents({}):,}")

        st.markdown("**Load history** - a repeated load updates documents, the count never grows")
        loads = list(database["load_runs"].find({}, {"run_id": 1, "started_at": 1, "status": 1,
                                                     "quality_status": 1, "counts": 1, "source": 1})
                     .sort("started_at", -1).limit(10))
        rows = []
        for r in loads:
            counts = r.get("counts") or {}
            rows.append({"load run": r.get("run_id"), "started (UTC)": str(r.get("started_at"))[:19],
                         "status": r.get("status"), "quality": r.get("quality_status"),
                         **{k: v for k, v in counts.items() if isinstance(v, (int, float))}})
        st.dataframe(pd.DataFrame(rows), hide_index=True, use_container_width=True)

        st.markdown("**Indexes on complaints**")
        idx = database[COMPLAINTS].index_information()
        st.dataframe(pd.DataFrame([{"index": n, "keys": ", ".join(f"{k} ({d})" for k, d in v["key"]),
                                    "unique": v.get("unique", n == "_id_")} for n, v in idx.items()]),
                     hide_index=True, use_container_width=True)

        st.markdown("**Example aggregation** - complaints per year and loan type")
        pipeline = [
            {"$group": {"_id": {"year": {"$year": "$date_received"}, "loan_type": "$loan_type"},
                        "complaints": {"$sum": 1}}},
            {"$sort": {"_id.year": 1}},
        ]
        st.code(json.dumps(pipeline, indent=2), language="json")
        agg = pd.DataFrame([{"year": d["_id"]["year"], "loan_type": d["_id"]["loan_type"],
                             "complaints": d["complaints"]} for d in database[COMPLAINTS].aggregate(pipeline)])
        if not agg.empty:
            fig = px.bar(agg, x="year", y="complaints", color="loan_type", barmode="group",
                         color_discrete_map={"Federal": FEDERAL, "Private": PRIVATE})
            fig.update_layout(height=320, margin=dict(l=10, r=10, t=10, b=10))
            st.plotly_chart(fig, use_container_width=True)
    except Exception as exc:  # noqa: BLE001
        st.error(f"MongoDB is not reachable: {exc}")
    st.info("Load the data again (run it twice: the number of complaints stays the same):  \n"
            "`docker compose --profile load run --rm loader`")

# ---------- Part 4 ----------
with part4:
    st.subheader("Analysis results (analytics/analysis.py)")
    if not ANALYTICS.exists():
        st.warning("analytics/outputs was not found.")
    else:
        def csv(name):
            return pd.read_csv(ANALYTICS / name)

        summary = csv("00_category_summary.csv")
        timely = csv("04_timely_response.csv")
        c = st.columns(4)
        for i, row in summary.iterrows():
            c[i].metric(f"{row['loan_type']} complaints", f"{row['distinct_complaints']:,}",
                        f"{row['percentage_of_dataset']:.1f}% of total", delta_color="off")
        for i, row in timely.iterrows():
            c[2 + i].metric(f"{row['loan_type']} timely response", f"{row['timely_percentage']:.1f}%")
        st.caption("February 2016 to November 2026, the period where federal and private can be compared.")

        left, right = st.columns(2)
        monthly = csv("01_monthly_complaints.csv")
        monthly["year"] = monthly["year_month"].str[:4]
        yearly = monthly.groupby(["year", "loan_type"], as_index=False)["complaint_count"].sum()
        fig = px.line(yearly, x="year", y="complaint_count", color="loan_type", markers=True,
                      title="Q1. How have complaints changed over time?",
                      color_discrete_map={"Federal": FEDERAL, "Private": PRIVATE})
        fig.update_layout(height=340, margin=dict(l=10, r=10, t=40, b=10))
        left.plotly_chart(fig, use_container_width=True)

        issues = csv("02_issue_distribution.csv")
        fig = px.bar(issues, x="percentage", y="issue_group", color="loan_type", barmode="group",
                     orientation="h", title="Q2. Which issues do borrowers report?",
                     color_discrete_map={"Federal": FEDERAL, "Private": PRIVATE})
        fig.update_layout(height=340, margin=dict(l=10, r=10, t=40, b=10), yaxis_title=None)
        right.plotly_chart(fig, use_container_width=True)

        with st.expander("All result tables"):
            for f in sorted(ANALYTICS.glob("*.csv")):
                st.markdown(f"**{f.name}**")
                st.dataframe(pd.read_csv(f), hide_index=True, use_container_width=True)
        st.caption("These are complaint counts only: they don't measure the number of borrowers, "
                   "loan volume or company quality.")
