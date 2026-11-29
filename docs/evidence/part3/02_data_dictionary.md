# Complaint document data dictionary (`complaints` collection)

Observed on a random sample of 2,000 documents. "Present" is the share of the sample where the field has a value. Field meanings are documented in `database/README.md`.

| Field | BSON type(s) | Present | Example |
|---|---|---:|---|
| `_id` | string | 100.0% | 3379937 |
| `complaint_id` | string | 100.0% | 3379937 |
| `date_received` | date | 100.0% | 2019-09-19T00:00:00+00:00 |
| `date_sent_to_company` | date | 100.0% | 2019-09-20T00:00:00+00:00 |
| `year` | int | 100.0% | 2019 |
| `month` | int | 100.0% | 9 |
| `days_to_company` | int | 100.0% | 1 |
| `loan_type` | string | 100.0% | Federal |
| `issue_group` | string | 100.0% | Dealing with lender or servicer |
| `product` | string | 100.0% | student loan |
| `sub_product` | string | 100.0% | Federal student loan servicing |
| `issue` | string | 100.0% | Dealing with your lender or servicer |
| `sub_issue` | string, null | 95.9% | Problem with customer service |
| `company` | string | 100.0% | Nelnet, Inc. |
| `state` | string, null | 98.8% | AZ |
| `zip_code` | string, null | 99.9% | 85924 |
| `submitted_via` | string | 100.0% | Phone |
| `tags` | null, string | 9.8% | Servicemember |
| `consumer_consent_provided` | null | 0.0% |  |
| `company_response_to_consumer` | string | 100.0% | Closed with explanation |
| `timely_response` | string | 100.0% | Yes |
| `consumer_disputed` | null | 0.0% |  |
| `company_public_response` | null, string | 19.2% | Company believes it acted appropriately as authorized by con |
| `consumer_complaint_narrative` | null | 0.0% |  |
| `year_month` | string | 100.0% | 2019-09 |
| `quality.missing_date_sent_to_company` | bool | 100.0% | False |
| `quality.negative_referral_interval` | bool | 100.0% | False |
| `quality.suspicious_reason` | null, string | 0.4% | negative_referral_interval |
| `source_labels.product` | string | 100.0% | Student loan |
| `source_labels.sub_product` | string | 100.0% | Federal student loan servicing |
| `source_labels.issue` | string | 100.0% | Dealing with your lender or servicer |
| `source_labels.date_received` | string | 100.0% | 2019-09-19 |
| `source_labels.date_sent_to_company` | string | 100.0% | 2019-09-20 |
| `lineage.source_type` | string | 100.0% | historical |
| `lineage.source_run_id` | null | 0.0% |  |
| `lineage.ingest_date` | string | 100.0% | 2026-11-26 |
| `lineage.run_completed_at` | null | 0.0% |  |
| `lineage.source_file` | string | 100.0% | file:///C:/Users/User/big_data_project/data/raw/cfpb/full_lo |
