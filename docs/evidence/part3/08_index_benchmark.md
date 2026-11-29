# Index benchmark (137,169 complaint documents, median of 5 runs)

| Query | Plan before | Docs examined before | Median ms before | Plan after (index) | Keys examined after | Docs examined after | Median ms after | Same result |
|---|---|---:|---:|---|---:|---:|---:|---|
| Federal complaints in the last 12 months (count) | COLLSCAN | 137169 | 52.6 | COUNT_SCAN (index only) (loan_type_date) | 17027 | 0 | 4.47 | True |
| Complaints in state CA, last 12 months, by month | COLLSCAN | 137169 | 49.62 | IXSCAN (state_date) | 2058 | 2058 | 3.75 | True |
| Issue 'Dealing with your lender or servicer', last 12 months, by loan type | COLLSCAN | 137169 | 54.5 | IXSCAN (issue_date) | 12168 | 12168 | 13.36 | True |
| Companies by volume with timely rate, last 12 months (Q8) | COLLSCAN | 137169 | 59.85 | IXSCAN (date_received) | 21152 | 21152 | 34.02 | True |
