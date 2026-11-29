# Issue label to `issue_group` mapping

Team decision: CFPB renamed several student-loan issue labels over time, so the serving layer adds `issue_group` and keeps the original `issue`. Counts are all complaints in MongoDB (full history).

| CFPB issue label | issue_group | Complaints | In mapping |
|---|---|---:|---|
| Incorrect information on your report | Credit reporting | 8,250 | yes |
| Improper use of your report | Credit reporting | 2,120 | yes |
| Problem with a company's investigation into an existing problem | Credit reporting | 1,580 | yes |
| Problem with a credit reporting company's investigation into an existing problem | Credit reporting | 1,065 | yes |
| Credit monitoring or identity theft protection services | Credit reporting | 400 | yes |
| Problem with fraud alerts or security freezes | Credit reporting | 167 | yes |
| Unable to get your credit report or credit score | Credit reporting | 64 | yes |
| Problem with credit report or credit score | Credit reporting | 6 | yes |
| Dealing with your lender or servicer | Dealing with lender or servicer | 68,040 | yes |
| Dealing with my lender or servicer | Dealing with lender or servicer | 17,620 | yes |
| Repaying your loan | Dealing with lender or servicer | 3,820 | yes |
| Getting a loan | Getting a loan | 2,776 | yes |
| Issue with income share agreement | Other | 228 | yes |
| Issue where my lender is my school | Other | 196 | yes |
| Struggling to repay your loan | Repayment difficulty | 20,415 | yes |
| Can't repay my loan | Repayment difficulty | 8,725 | yes |
| Problems when you are unable to pay | Repayment difficulty | 1,697 | yes |

| issue_group | Complaints |
|---|---:|
| Dealing with lender or servicer | 89,480 |
| Repayment difficulty | 30,837 |
| Credit reporting | 13,652 |
| Getting a loan | 2,776 |
| Other | 424 |
| **Total** | **137,169** |
