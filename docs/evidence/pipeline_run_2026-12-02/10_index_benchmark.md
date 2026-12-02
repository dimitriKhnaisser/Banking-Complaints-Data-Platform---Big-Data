# Index benchmark (137,245 complaint documents, median of 5 runs)

| Query | Plan before | Docs examined before | Median ms before | Plan after (index) | Keys examined after | Docs examined after | Median ms after | Same result |
|---|---|---:|---:|---|---:|---:|---:|---|
| Federal complaints in the last 12 months (count) | COLLSCAN | 137245 | 41.96 | COUNT_SCAN (index only) (loan_type_date) | 17086 | 0 | 3.41 | True |
| Complaints in state CA, last 12 months, by month | COLLSCAN | 137245 | 38.82 | IXSCAN (state_date) | 2065 | 2065 | 3.04 | True |
| Issue 'Dealing with your lender or servicer', last 12 months, by loan type | COLLSCAN | 137245 | 47.2 | IXSCAN (issue_date) | 12218 | 12218 | 13.18 | True |
| Companies by volume with timely rate, last 12 months (Q8) | COLLSCAN | 137245 | 52.11 | IXSCAN (date_received) | 21231 | 21231 | 30.44 | True |
