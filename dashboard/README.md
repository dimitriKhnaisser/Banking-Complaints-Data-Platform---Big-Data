# Student Loan Complaints Dashboard - Operating Guide

## 1. Overview

The Student Loan Complaints Dashboard is an interactive Streamlit application developed for the CFPB Student Loan Complaints Analysis project.

It allows users to explore complaints across two loan types:

- Federal: CFPB sub-product "Federal student loan servicing"
- Private: CFPB sub-products "Private student loan" and "Non-federal student loan" (an older name for private loans)

The dashboard presents complaint trends, issue composition, geographic distribution, company response classifications, response timeliness, referral intervals, submission channels and the companies with the most complaints.

It reads its data from the MongoDB database built in Part 3. It uses the same queries as Part 3 (`database/queries.py`), so the dashboard and the database always show the same numbers. It does not read raw CFPB files.

## 2. Requirements

The dashboard requires:

- Python
- MongoDB, loaded by Part 3 (`python -m database.load`)
- pandas
- Streamlit
- Plotly
- The Part 3 packages (pymongo, python-dotenv), installed automatically

The dashboard dependencies are listed in:

`dashboard/requirements.txt`

Install them from the project root:

```powershell
python -m pip install -r .\dashboard\requirements.txt
```

The dashboard uses the same MongoDB settings as Part 3. They are read from the `.env` file.

## 3. Data source

The dashboard reads three MongoDB collections:

| Collection | Used for |
|---|---|
| `complaint_stats_monthly` | Most charts (monthly totals) |
| `complaints` | The company filter, the company table and the referral-interval table |
| `load_runs` | The freshness and quality section (latest load) |

The data must be loaded before the dashboard starts:

```powershell
docker compose up -d mongodb
python -m database.load --curated data/curated/cfpb
```

## 4. Starting the dashboard

Open PowerShell in the project root directory.

Activate the project's virtual environment if it is not already active:

```powershell
.\.venv\Scripts\Activate.ps1
```

Start the application:

```powershell
python -m streamlit run .\dashboard\app.py
```

Or start it with Docker, together with MinIO and MongoDB:

```powershell
docker compose up -d
```

Streamlit will provide a local URL, normally:

```text
http://localhost:8501
```

Open that address in a web browser.

To stop the application, return to PowerShell and press:

`Ctrl + C`

## 5. Dashboard sections

### 5.1 Data freshness and quality

This section displays:

- Latest complaint receipt date
- When the database was last refreshed
- Days since the latest complaint
- Pipeline quality status from Spark (pass, warning or fail) and its warnings
- Last raw ingestion time
- Field completeness table from the Spark quality report

### 5.2 Selected reporting scope

This section summarizes the selected reporting period and the number of selected loan types, states, issue groups, channels and companies.

### 5.3 Complaint overview

The dashboard displays four headline measures:

| Metric | Definition |
|---|---|
| Total complaints | Number of distinct complaint IDs in the selection |
| Timely responses | Records with `timely_response = Yes` |
| Untimely responses | Records with `timely_response = No` |
| Timely response rate | Timely responses divided by valid Yes/No responses |

The timely response percentage is calculated as:

\[
\text{Timely response rate} =
\frac{\text{Yes}}{\text{Yes}+\text{No}}\times100
\]

Only valid Yes and No responses are included in the denominator.

### 5.4 Monthly complaint trends

This line chart shows monthly complaint counts by loan type.

It uses complaint receipt dates and updates according to the selected filters. Months that are not fully covered by the data are marked as incomplete.

Below the chart, a table shows yearly counts and the change from the previous year. The change is only shown when both years are complete.

### 5.5 Issue composition

This chart shows the share of each issue group within each loan type.

Issue groups combine CFPB issue labels that were renamed over time. A switch above the chart shows the original CFPB labels instead.

Percentages are used so that loan types of different sizes can be compared. The counts appear when hovering over a bar.

### 5.6 Geographic comparison

This chart displays complaint counts across the 15 states with the highest combined complaint volume in the current selection.

Records with missing or invalid state values are excluded from this chart. Their numbers are shown under the chart.

Counts are not adjusted for population.

### 5.7 Company response comparison

This stacked bar chart presents recorded company response classifications by loan type, as percentages.

These classifications should not be interpreted as direct evidence of consumer satisfaction or successful issue resolution.

### 5.8 Timely response comparison

This section compares timely response percentages across loan types.

It also provides a table containing:

- Timely responses (Yes)
- Untimely responses (No)
- Other or missing values
- Timely response percentage

### 5.9 Referral interval

This table shows the number of days between the CFPB receiving a complaint and sending it to the company.

It includes the average, the median, the 90th percentile and the share of complaints sent on the same day. Negative and missing intervals are counted separately and excluded.

This is not the time the company took to resolve the complaint.

### 5.10 Complaint submission channels

This chart compares complaint submission channels, such as Web, Phone, Postal mail, Fax and Referral.

### 5.11 Companies

This table lists the companies with the most complaints, with their timely response rate and average days to company.

It is not a quality ranking. Companies that service more loans receive more complaints.

## 6. Using the filters

The sidebar provides interactive filters. Leaving a filter empty includes all values.

### Earlier complaints

The option to include complaints received before February 2016 is disabled by default. CFPB published no federal student-loan complaints before then, so a fair comparison starts in February 2016.

### Complaint receipt period

Select a range of months to restrict the reporting period.

### Loan type

Select Federal, Private or both.

### State

Select one or more states. Complaints without a state appear as "Missing".

### Issue group

Select one or more issue groups.

### Submission channel

Select one or more complaint submission channels.

### Company

Optionally select specific companies.

All dashboard metrics and charts recalculate using the selected filters.

Use the **Reset all filters** button in the sidebar to clear every filter.

## 7. Analytical definitions and interpretation

- Complaint counts represent records in the CFPB dataset, not complaint rates among all borrowers.
- Timely response measures the recorded timeliness classification, not consumer satisfaction.
- Company response classifications do not independently establish whether an issue was resolved.
- The `days_to_company` field represents the interval between complaint receipt and referral to the company. It is not a resolution time.
- "Private" includes the older CFPB label "Non-federal student loan".
- Comparisons start in February 2016 by default.
- The latest reporting month may be incomplete.

Comparisons should therefore be interpreted descriptively rather than as evidence of causation or company service quality.

## 8. Data quality considerations

The curated dataset contains quality indicators that should be considered when interpreting results.

The dataset loaded on 2 December 2026 contained:

| Indicator | Observed value |
|---|---:|
| Curated complaints | 137,245 |
| Invalid state records | 7 |
| Negative referral intervals | 225 |
| Missing receipt dates | 0 |
| Missing state values | 1,305 |

Negative referral intervals are excluded from referral-interval calculations. Invalid and missing state values are excluded from the geographic comparison.

These values describe that load and may change after future pipeline runs.

## 9. Troubleshooting

| Problem | Recommended action |
|---|---|
| "The MongoDB serving database is unavailable" | Start MongoDB with `docker compose up -d mongodb` and check the `.env` passwords. |
| "MongoDB contains no complaint records" | Run `python -m database.load` to load the curated data. |
| Missing Python package | Install dependencies using `dashboard/requirements.txt`. |
| Port 8501 is already in use | Stop the other Streamlit process or use another available port. |
| Dashboard does not reflect recent data | Results are kept for 5 minutes. Wait, or restart Streamlit. |
| No complaints match the filters | Expand the date range or clear a filter. |
| A chart has no geographic results | Check whether the selected records contain valid state values. |

## 10. Running the dashboard after a pipeline update

After the data pipeline produces a new curated dataset:

1. Reload MongoDB with `python -m database.load`.
2. Restart Streamlit, or wait 5 minutes.
3. Refresh the browser.
4. Check the latest complaint date, database refresh time and quality status.
5. Verify that headline metrics reflect the updated dataset.

## 11. Project files

| File or directory | Purpose |
|---|---|
| `dashboard/app.py` | Streamlit dashboard application |
| `dashboard/requirements.txt` | Dashboard dependencies |
| `dashboard/Dockerfile` | Docker image for the dashboard |
| `database/queries.py` | Queries used by the dashboard |
| `analytics/analysis.py` | Reproducible analytical calculations |
| `analytics/outputs/` | Generated analytical CSV outputs |

## 12. Conclusion

The dashboard provides an interactive analytical interface for exploring CFPB student-loan complaints.

It supports comparisons across loan types, reporting periods, complaint issues, states, submission channels and company response classifications.

Its results should be interpreted in the context of the dataset's coverage, completeness and documented limitations.
