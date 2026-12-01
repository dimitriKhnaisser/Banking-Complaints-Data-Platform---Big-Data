# Student Loan Complaints Dashboard - Operating Guide

## 1. Overview

The Student Loan Complaints Dashboard is an interactive Streamlit application developed for the CFPB Student Loan Complaints Analysis project.

It allows users to explore complaints across three categories:

- Federal student loan servicing
- Private student loan
- Non-federal student loan

The dashboard presents complaint trends, issue composition, geographic distribution, company response classifications, response timeliness and submission channels.

It uses the validated, curated complaint-level Parquet dataset produced by the project's data pipeline.

## 2. Requirements

The dashboard requires:

- Python
- pandas
- PyArrow
- Streamlit
- Plotly

The dashboard dependencies are listed in:

`analytics/dashboard_requirements.txt`

Install them from the project root:

```powershell
python -m pip install -r .\analytics\dashboard_requirements.txt
```

## 3. Dataset location

The dashboard reads the curated Parquet dataset from:

```text
data/
â””â”€â”€ curated/
    â””â”€â”€ cfpb/
        â””â”€â”€ curated/
```

The application expects the curated dataset to exist before it starts.

If the dataset is missing, run the project's data pipeline first.

The dashboard does not read individual raw CFPB source files or depend on the pre-aggregated analytical CSV outputs.

## 4. Starting the dashboard

Open PowerShell in the project root directory.

Activate the project's virtual environment if it is not already active:

```powershell
.\.venv\Scripts\Activate.ps1
```

Start the application:

```powershell
python -m streamlit run .\analytics\dashboard.py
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
- Data ingestion date
- Number of records with invalid state values
- Number of negative referral intervals
- Number of records with missing complaint receipt dates

The ingestion date represents when the dataset was ingested. It is not necessarily the date of the latest complaint or the pipeline completion timestamp.

### 5.2 Selected reporting scope

This section summarizes the selected reporting period and the number of selected categories, states, issues and submission channels.

### 5.3 Complaint overview

The dashboard displays four headline measures:

| Metric | Definition |
|---|---|
| Total complaints | Number of filtered complaint records |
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

This line chart shows monthly complaint counts by loan category.

It uses complaint receipt dates and updates according to the selected filters.

### 5.5 Issue composition

This chart compares complaint counts across reported issues and loan categories.

It helps identify the most frequently recorded complaint issues in the selected dataset.

### 5.6 Geographic comparison

This chart displays complaint counts across the 15 states with the highest combined complaint volume in the current selection.

Records with missing or invalid state values are excluded from this geographic comparison, but missing-state records remain included in the overall complaint analysis when the corresponding filter option is enabled.

### 5.7 Company response comparison

This stacked bar chart presents recorded company response classifications by loan category.

Missing response classifications are displayed separately.

These classifications should not be interpreted as direct evidence of consumer satisfaction or successful issue resolution.

### 5.8 Timely response comparison

This section compares timely response percentages across the selected loan categories.

It also provides a table containing:

- Timely responses (Yes)
- Untimely responses (No)
- Valid response total
- Timely response percentage

### 5.9 Complaint submission channels

This chart compares complaint submission channels, such as Web, Phone, Postal, Fax and Referral.

## 6. Using the filters

The sidebar provides interactive filters.

### Date filter

Select a complaint receipt date range to restrict the reporting period.

### Loan category

Select one or more student-loan categories.

### State

Select one or more states.

The option to include complaints with missing state values is enabled by default. This ensures that missing geographic information does not automatically remove records from the overall complaint analysis.

### Issue

Select one or more complaint issues.

### Submission channel

Select one or more complaint submission channels.

### Company

Optionally select specific companies. Leaving this filter empty includes all companies.

All dashboard metrics and charts recalculate using the filtered complaint records.

Use the reset button in the sidebar to restore the default filter selections.

## 7. Analytical definitions and interpretation

- Complaint counts represent records in the CFPB dataset, not complaint rates among all borrowers.
- Timely response measures the recorded timeliness classification, not consumer satisfaction.
- Company response classifications do not independently establish whether an issue was resolved.
- The `days_to_company` field represents the interval between complaint receipt and referral to the company. It is not a resolution time.
- Federal, private and non-federal student-loan categories have different historical coverage.
- Non-federal student loans are analyzed separately from private student loans.
- The latest reporting month may be incomplete.

Comparisons should therefore be interpreted descriptively rather than as evidence of causation or company service quality.

## 8. Data quality considerations

The curated dataset contains quality indicators that should be considered when interpreting results.

The latest validated dataset used during dashboard development contained:

| Indicator | Observed value |
|---|---:|
| Curated complaints | 137,195 |
| Invalid state records | 7 |
| Negative referral intervals | 225 |
| Missing receipt dates | 0 |
| Missing state values | 1,305 |

Negative referral intervals are excluded from referral-interval calculations in the analytical outputs. Invalid and missing state values are excluded from geographic comparisons.

These values describe the dataset used during development and may change after future pipeline runs.

## 9. Troubleshooting

| Problem | Recommended action |
|---|---|
| Dashboard cannot find the Parquet dataset | Confirm that the curated dataset exists at the expected path and run the data pipeline if necessary. |
| Missing Python package | Install dependencies using `analytics/dashboard_requirements.txt`. |
| Port 8501 is already in use | Stop the other Streamlit process or use another available port. |
| Dashboard does not reflect recent data | Refresh the browser and restart Streamlit if necessary. |
| No complaints match the filters | Expand the date range or change the selected filter values. |
| A chart has no geographic results | Check whether the selected records contain valid state values. |

## 10. Running the dashboard after a pipeline update

After the data pipeline produces a new curated dataset:

1. Confirm that the curated dataset is available.
2. Stop the running Streamlit application.
3. Restart the application using the startup command.
4. Refresh the browser.
5. Check the latest complaint date, ingestion date and quality indicators.
6. Verify that headline metrics reflect the updated dataset.

The dashboard uses Streamlit caching. Restarting the application ensures that cached data is reloaded.

## 11. Project files

| File or directory | Purpose |
|---|---|
| `analytics/dashboard.py` | Streamlit dashboard application |
| `analytics/dashboard_requirements.txt` | Dashboard dependencies |
| `analytics/analysis.py` | Reproducible analytical calculations |
| `analytics/outputs/` | Generated analytical CSV outputs |
| `data/curated/cfpb/curated/` | Curated complaint-level Parquet dataset |

## 12. Conclusion

The dashboard provides an interactive analytical interface for exploring CFPB student-loan complaints.

It supports comparisons across loan categories, reporting periods, complaint issues, states, submission channels and company response classifications.

Its results should be interpreted in the context of the dataset's coverage, completeness and documented limitations.

