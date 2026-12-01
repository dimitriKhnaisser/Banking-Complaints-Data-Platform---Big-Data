# Analytics Lead Guide - Banking Complaints Data Platform

## 1. Overview

This document describes the analytical component of the Banking Complaints Data Platform.

The Analytics Lead is responsible for transforming curated CFPB consumer complaint data into meaningful analytical outputs that support the study of student loan complaints.

The analysis focuses on complaint trends, reported issues, company responses, timely responses, referral intervals, geographic distribution, and submission channels.

## 2. Analytical Objectives

The main objectives are to:

- Analyse student loan complaint trends over time.
- Identify the most frequently reported complaint issues.
- Examine company response patterns.
- Measure companies' timely response rates.
- Analyse the time between complaint receipt and referral to companies.
- Explore geographic and submission-channel distributions.
- Produce reliable, reproducible analytical datasets for the dashboard.

## 3. Data Source and Input

The analysis uses the curated CFPB complaint dataset.

**Input directory:**

`data/curated/cfpb/curated`

The analytical script reads the curated data rather than directly processing the original historical ZIP files or API responses.

## 4. Analytical Methodology

The analysis is implemented in:

`analytics/analysis.py`

The script performs the following operations:

1. Loads the curated complaint data.
2. Checks the required columns.
3. Validates complaint IDs for missing and duplicate values.
4. Validates receipt dates.
5. Checks the expected student loan categories.
6. Calculates analytical metrics.
7. Generates CSV files in `analytics/outputs/`.

## 5. Main Analytical Questions

### 5.1 Complaint Trends

**Question:** How do student loan complaints change over time?

The analysis groups complaints by month and loan category.

Output: `01_monthly_complaints.csv`

### 5.2 Issue Distribution

**Question:** What are the most frequently reported student loan complaint issues?

The analysis counts complaints by issue and category.

Output: `02_issue_distribution.csv`

### 5.3 Company Response Outcomes

**Question:** How do companies respond to student loan complaints?

The analysis examines company response categories and their frequencies.

Output: `03_company_responses.csv`

### 5.4 Timely Company Responses

**Question:** What proportion of companies' responses are classified as timely?

The timely response rate is calculated as:

Timely Response Rate = (Yes / (Yes + No)) Ã— 100

Only valid Yes and No records are included in the denominator.

Output: `04_timely_response.csv`

### 5.5 Receipt-to-Referral Intervals

**Question:** How much time passes between complaint receipt and referral to a company?

The analysis calculates:

- Mean referral interval.
- Median referral interval.
- Minimum referral interval.
- Maximum referral interval.
- Number of valid observations.

Records with missing referral dates or negative intervals are excluded from this calculation.

Output: `05_referral_intervals.csv`

## 6. Supporting Analysis

Two additional analyses provide further context.

### 6.1 Geographic Distribution

Examines the distribution of complaints across states.

Output: `06_state_distribution.csv`

### 6.2 Submission Channels

Examines how consumers submit complaints.

Output: `07_submission_channels.csv`

## 7. Key Analytical Results

The analysed dataset contains **137,195 complaints**.

| Student loan category | Complaints | Percentage |
|---|---:|---:|
| Federal student loan servicing | 88,860 | 64.77% |
| Private student loan | 26,053 | 18.99% |
| Non-federal student loan | 22,282 | 16.24% |
| **Total** | **137,195** | **100%** |

### 7.1 Timely Responses

- Timely responses: 121,938
- Untimely responses: 15,257
- Overall timely response rate: 88.88%

### 7.2 Federal Student Loan Findings

- Most common issue: Dealing with your lender or servicer.
- Number of complaints for this issue: 53,693.
- Share of federal complaints: 60.42%.
- Most common company response: Closed with explanation.
- Number of complaints with this response: 74,188.
- Share of federal complaints: 83.49%.

## 8. Generated Analytical Files

All analytical outputs are stored in:

`analytics/outputs/`

| File | Purpose |
|---|---|
| `00_category_summary.csv` | Summary by student loan category |
| `01_monthly_complaints.csv` | Monthly complaint trends |
| `02_issue_distribution.csv` | Complaint issue distribution |
| `03_company_responses.csv` | Company response outcomes |
| `04_timely_response.csv` | Timely response calculations |
| `05_referral_intervals.csv` | Receipt-to-referral intervals |
| `06_state_distribution.csv` | Geographic distribution |
| `07_submission_channels.csv` | Complaint submission channels |

## 9. Data Quality and Limitations

The analysis identifies data-quality issues, including:

- 225 negative referral intervals.
- 7 invalid state values.

These records require careful interpretation and are handled according to the validation and filtering rules implemented in the analysis.

Other limitations include:

- Historical data coverage differs between student loan categories.
- Some records contain missing values.
- Complaint counts do not represent the total number of customers of a company.
- Timely responses do not necessarily indicate customer satisfaction or successful resolution.
- The analysis describes observed patterns and does not establish causal relationships.

## 10. Reproducibility

To regenerate the analytical outputs, activate the project's Python environment and run:

```powershell
python .\analytics\analysis.py
```

The generated CSV files will be saved in:

`analytics/outputs/`

The analytical CSV outputs are generated for reporting and further analysis. The Streamlit dashboard reads the curated complaint-level Parquet dataset directly from `data/curated/cfpb/curated`.

## 11. Analytics Lead Responsibilities

The Analytics Lead is responsible for:

- Understanding and validating the curated dataset.
- Defining analytical questions and metrics.
- Implementing the analysis in Python.
- Producing and validating analytical CSV outputs.
- Interpreting the results.
- Documenting the methodology and limitations.
- Providing reliable analytical outputs to the Visualisation Lead.

## 12. Conclusion

The analytical component transforms curated CFPB student loan complaint records into structured datasets and measurable indicators.

These outputs provide the foundation for the project's dashboard and support the interpretation of complaint patterns, company responses, and consumer complaint trends.

