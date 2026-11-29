# Aggregation query examples

Default comparison window: from 2016-02 (team decision). Each query lists the collection it reads, the exact MongoDB pipeline and the first result rows. Full results: `07_query_results.json`.

## q1_monthly_volume_by_loan_type

Q1. Complaints per month for each loan type (trend). The latest month is flagged partial.

Collection: `complaint_stats_monthly` · Filters: `{"date_from": "2016-02"}` · Rows: 260

```json
[
  {
    "$match": {
      "month_start": {
        "$gte": {
          "$date": "2016-02-01T00:00:00Z"
        }
      }
    }
  },
  {
    "$group": {
      "_id": {
        "year_month": "$year_month",
        "loan_type": "$loan_type"
      },
      "complaints": {
        "$sum": "$complaint_count"
      }
    }
  },
  {
    "$project": {
      "_id": 0,
      "year_month": "$_id.year_month",
      "loan_type": "$_id.loan_type",
      "complaints": 1
    }
  },
  {
    "$sort": {
      "year_month": 1,
      "loan_type": 1
    }
  }
]
```

| complaints | year_month | loan_type | partial |
|---|---|---|---|
| 37 | 2016-02 | Federal | False |
| 339 | 2016-02 | Private | False |
| 455 | 2016-03 | Federal | False |
| 362 | 2016-03 | Private | False |
| 495 | 2016-04 | Federal | False |


## q1b_yearly_volume_by_loan_type

Q1b. Complaints per year for each loan type, with the change from the previous year.

Collection: `complaint_stats_monthly` · Filters: `{"date_from": "2016-02"}` · Rows: 22

```json
[
  {
    "$match": {
      "month_start": {
        "$gte": {
          "$date": "2016-02-01T00:00:00Z"
        }
      }
    }
  },
  {
    "$group": {
      "_id": {
        "year": "$year",
        "loan_type": "$loan_type"
      },
      "complaints": {
        "$sum": "$complaint_count"
      }
    }
  },
  {
    "$project": {
      "_id": 0,
      "year": "$_id.year",
      "loan_type": "$_id.loan_type",
      "complaints": 1
    }
  },
  {
    "$sort": {
      "loan_type": 1,
      "year": 1
    }
  }
]
```

| complaints | year | loan_type | partial | change_from_previous_year |
|---|---|---|---|---|
| 4067 | 2016 | Federal | True | None |
| 10636 | 2017 | Federal | False | None |
| 5632 | 2018 | Federal | False | -0.4705 |
| 4936 | 2019 | Federal | False | -0.1236 |
| 2928 | 2020 | Federal | False | -0.4068 |


## q2_issue_group_mix_by_loan_type

Q2. Issue-group mix within each loan type (count and share). Groups merge renamed CFPB labels.

Collection: `complaint_stats_monthly` · Filters: `{"date_from": "2016-02"}` · Rows: 9

```json
[
  {
    "$match": {
      "month_start": {
        "$gte": {
          "$date": "2016-02-01T00:00:00Z"
        }
      }
    }
  },
  {
    "$group": {
      "_id": {
        "group": {
          "$ifNull": [
            "$loan_type",
            "Missing"
          ]
        },
        "value": {
          "$ifNull": [
            "$issue_group",
            "Missing"
          ]
        }
      },
      "complaints": {
        "$sum": "$complaint_count"
      }
    }
  },
  {
    "$group": {
      "_id": "$_id.group",
      "total": {
        "$sum": "$complaints"
      },
      "values": {
        "$push": {
          "value": "$_id.value",
          "complaints": "$complaints"
        }
      }
    }
  },
  {
    "$unwind": "$values"
  },
  {
    "$project": {
      "_id": 0,
      "loan_type": "$_id",
      "issue_group": "$values.value",
      "complaints": "$values.complaints",
      "group_total": "$total",
      "share": {
        "$cond": [
          {
            "$gt": [
              "$total",
              0
            ]
          },
          {
            "$round": [
              {
                "$divide": [
                  "$values.complaints",
                  "$total"
                ]
              },
              4
            ]
          },
          null
        ]
      }
    }
  },
  {
    "$sort": {
      "loan_type": 1,
      "complaints": -1,
      "issue_group": 1
    }
  }
]
```

| loan_type | issue_group | complaints | group_total | share |
|---|---|---|---|---|
| Federal | Dealing with lender or servicer | 61339 | 88844 | 0.6904 |
| Federal | Repayment difficulty | 16144 | 88844 | 0.1817 |
| Federal | Credit reporting | 11358 | 88844 | 0.1278 |
| Federal | Getting a loan | 3 | 88844 | 0.0 |
| Private | Dealing with lender or servicer | 18990 | 33364 | 0.5692 |


## q2b_detailed_issue_mix_by_loan_type

Q2b. Issue mix with the original CFPB labels, for drill-down.

Collection: `complaint_stats_monthly` · Filters: `{"date_from": "2016-02"}` · Rows: 27

```json
[
  {
    "$match": {
      "month_start": {
        "$gte": {
          "$date": "2016-02-01T00:00:00Z"
        }
      }
    }
  },
  {
    "$group": {
      "_id": {
        "group": {
          "$ifNull": [
            "$loan_type",
            "Missing"
          ]
        },
        "value": {
          "$ifNull": [
            "$issue",
            "Missing"
          ]
        }
      },
      "complaints": {
        "$sum": "$complaint_count"
      }
    }
  },
  {
    "$group": {
      "_id": "$_id.group",
      "total": {
        "$sum": "$complaints"
      },
      "values": {
        "$push": {
          "value": "$_id.value",
          "complaints": "$complaints"
        }
      }
    }
  },
  {
    "$unwind": "$values"
  },
  {
    "$project": {
      "_id": 0,
      "loan_type": "$_id",
      "issue": "$values.value",
      "complaints": "$values.complaints",
      "group_total": "$total",
      "share": {
        "$cond": [
          {
            "$gt": [
              "$total",
              0
            ]
          },
          {
            "$round": [
              {
                "$divide": [
                  "$values.complaints",
                  "$total"
                ]
              },
              4
            ]
          },
          null
        ]
      }
    }
  },
  {
    "$sort": {
      "loan_type": 1,
      "complaints": -1,
      "issue": 1
    }
  }
]
```

| loan_type | issue | complaints | group_total | share |
|---|---|---|---|---|
| Federal | Dealing with your lender or servicer | 53682 | 88844 | 0.6042 |
| Federal | Struggling to repay your loan | 13559 | 88844 | 0.1526 |
| Federal | Dealing with my lender or servicer | 7657 | 88844 | 0.0862 |
| Federal | Incorrect information on your report | 6854 | 88844 | 0.0771 |
| Federal | Can't repay my loan | 2585 | 88844 | 0.0291 |


## q2c_sub_issue_mix_by_loan_type

Q2c. Sub-issues within each (loan type, issue). Some issues have no sub-issue by design, so an

Collection: `complaints` · Filters: `{"date_from": "2016-02"}` · Rows: 117

```json
[
  {
    "$match": {
      "date_received": {
        "$gte": {
          "$date": "2016-02-01T00:00:00Z"
        }
      }
    }
  },
  {
    "$group": {
      "_id": {
        "loan_type": "$loan_type",
        "issue": {
          "$ifNull": [
            "$issue",
            "Missing"
          ]
        },
        "sub_issue": {
          "$ifNull": [
            "$sub_issue",
            "No sub-issue"
          ]
        }
      },
      "complaints": {
        "$sum": 1
      }
    }
  },
  {
    "$group": {
      "_id": {
        "loan_type": "$_id.loan_type",
        "issue": "$_id.issue"
      },
      "total": {
        "$sum": "$complaints"
      },
      "values": {
        "$push": {
          "sub_issue": "$_id.sub_issue",
          "complaints": "$complaints"
        }
      }
    }
  },
  {
    "$unwind": "$values"
  },
  {
    "$project": {
      "_id": 0,
      "loan_type": "$_id.loan_type",
      "issue": "$_id.issue",
      "sub_issue": "$values.sub_issue",
      "complaints": "$values.complaints",
      "issue_total": "$total",
      "share_within_issue": {
        "$cond": [
          {
            "$gt": [
              "$total",
              0
            ]
          },
          {
            "$round": [
              {
                "$divide": [
                  "$values.complaints",
                  "$total"
                ]
              },
              4
            ]
          },
          null
        ]
      }
    }
  },
  {
    "$sort": {
      "loan_type": 1,
      "issue_total": -1,
      "issue": 1,
      "complaints": -1
    }
  }
]
```

| loan_type | issue | sub_issue | complaints | issue_total | share_within_issue |
|---|---|---|---|---|---|
| Federal | Dealing with your lender or servicer | Received bad information about your loan | 19697 | 53682 | 0.3669 |
| Federal | Dealing with your lender or servicer | Trouble with how payments are being handled | 18180 | 53682 | 0.3387 |
| Federal | Dealing with your lender or servicer | Problem with customer service | 7096 | 53682 | 0.1322 |
| Federal | Dealing with your lender or servicer | Need information about your loan balance or loan terms | 4015 | 53682 | 0.0748 |
| Federal | Dealing with your lender or servicer | Don't agree with the fees charged | 3907 | 53682 | 0.0728 |


## q3_response_mix_by_loan_type

Q3. Company response categories within each loan type (count and share).

Collection: `complaint_stats_monthly` · Filters: `{"date_from": "2016-02"}` · Rows: 12

```json
[
  {
    "$match": {
      "month_start": {
        "$gte": {
          "$date": "2016-02-01T00:00:00Z"
        }
      }
    }
  },
  {
    "$group": {
      "_id": {
        "group": {
          "$ifNull": [
            "$loan_type",
            "Missing"
          ]
        },
        "value": {
          "$ifNull": [
            "$company_response_to_consumer",
            "Missing"
          ]
        }
      },
      "complaints": {
        "$sum": "$complaint_count"
      }
    }
  },
  {
    "$group": {
      "_id": "$_id.group",
      "total": {
        "$sum": "$complaints"
      },
      "values": {
        "$push": {
          "value": "$_id.value",
          "complaints": "$complaints"
        }
      }
    }
  },
  {
    "$unwind": "$values"
  },
  {
    "$project": {
      "_id": 0,
      "loan_type": "$_id",
      "company_response_to_consumer": "$values.value",
      "complaints": "$values.complaints",
      "group_total": "$total",
      "share": {
        "$cond": [
          {
            "$gt": [
              "$total",
              0
            ]
          },
          {
            "$round": [
              {
                "$divide": [
                  "$values.complaints",
                  "$total"
                ]
              },
              4
            ]
          },
          null
        ]
      }
    }
  },
  {
    "$sort": {
      "loan_type": 1,
      "complaints": -1,
      "company_response_to_consumer": 1
    }
  }
]
```

| loan_type | company_response_to_consumer | complaints | group_total | share |
|---|---|---|---|---|
| Federal | Closed with explanation | 74167 | 88844 | 0.8348 |
| Federal | Untimely response | 8568 | 88844 | 0.0964 |
| Federal | Closed with non-monetary relief | 3994 | 88844 | 0.045 |
| Federal | In progress | 1185 | 88844 | 0.0133 |
| Federal | Closed with monetary relief | 874 | 88844 | 0.0098 |


## q4_timely_rate_by_loan_type

Q4. Timely rate = Yes / (Yes + No). Other and missing values are counted separately and are

Collection: `complaint_stats_monthly` · Filters: `{"date_from": "2016-02"}` · Rows: 2

```json
[
  {
    "$match": {
      "month_start": {
        "$gte": {
          "$date": "2016-02-01T00:00:00Z"
        }
      }
    }
  },
  {
    "$group": {
      "_id": "$loan_type",
      "complaints": {
        "$sum": "$complaint_count"
      },
      "timely_yes": {
        "$sum": {
          "$cond": [
            {
              "$eq": [
                "$timely_response",
                "Yes"
              ]
            },
            "$complaint_count",
            0
          ]
        }
      },
      "timely_no": {
        "$sum": {
          "$cond": [
            {
              "$eq": [
                "$timely_response",
                "No"
              ]
            },
            "$complaint_count",
            0
          ]
        }
      }
    }
  },
  {
    "$project": {
      "_id": 0,
      "loan_type": "$_id",
      "complaints": 1,
      "timely_yes": 1,
      "timely_no": 1,
      "excluded_other_or_missing": {
        "$subtract": [
          "$complaints",
          {
            "$add": [
              "$timely_yes",
              "$timely_no"
            ]
          }
        ]
      },
      "timely_rate": {
        "$cond": [
          {
            "$gt": [
              {
                "$add": [
                  "$timely_yes",
                  "$timely_no"
                ]
              },
              0
            ]
          },
          {
            "$round": [
              {
                "$divide": [
                  "$timely_yes",
                  {
                    "$add": [
                      "$timely_yes",
                      "$timely_no"
                    ]
                  }
                ]
              },
              4
            ]
          },
          null
        ]
      }
    }
  },
  {
    "$sort": {
      "loan_type": 1
    }
  }
]
```

| complaints | timely_yes | timely_no | loan_type | excluded_other_or_missing | timely_rate |
|---|---|---|---|---|---|
| 88844 | 74545 | 14299 | Federal | 0 | 0.8391 |
| 33364 | 32670 | 694 | Private | 0 | 0.9792 |


## q5_state_distribution_by_loan_type

Q5. Complaints by state for each loan type, with each state's share of that loan type.

Collection: `complaint_stats_monthly` · Filters: `{"date_from": "2016-02"}` · Rows: 122

```json
[
  {
    "$match": {
      "month_start": {
        "$gte": {
          "$date": "2016-02-01T00:00:00Z"
        }
      }
    }
  },
  {
    "$group": {
      "_id": {
        "group": {
          "$ifNull": [
            "$loan_type",
            "Missing"
          ]
        },
        "value": {
          "$ifNull": [
            "$state",
            "Missing"
          ]
        }
      },
      "complaints": {
        "$sum": "$complaint_count"
      }
    }
  },
  {
    "$group": {
      "_id": "$_id.group",
      "total": {
        "$sum": "$complaints"
      },
      "values": {
        "$push": {
          "value": "$_id.value",
          "complaints": "$complaints"
        }
      }
    }
  },
  {
    "$unwind": "$values"
  },
  {
    "$project": {
      "_id": 0,
      "loan_type": "$_id",
      "state": "$values.value",
      "complaints": "$values.complaints",
      "group_total": "$total",
      "share": {
        "$cond": [
          {
            "$gt": [
              "$total",
              0
            ]
          },
          {
            "$round": [
              {
                "$divide": [
                  "$values.complaints",
                  "$total"
                ]
              },
              4
            ]
          },
          null
        ]
      }
    }
  },
  {
    "$sort": {
      "loan_type": 1,
      "complaints": -1,
      "state": 1
    }
  }
]
```

| loan_type | state | complaints | group_total | share |
|---|---|---|---|---|
| Federal | CA | 8858 | 88844 | 0.0997 |
| Federal | TX | 6667 | 88844 | 0.075 |
| Federal | FL | 6026 | 88844 | 0.0678 |
| Federal | NY | 5772 | 88844 | 0.065 |
| Federal | GA | 4346 | 88844 | 0.0489 |


## q6_channel_mix_by_loan_type

Q6. Submission channel (web, phone, referral, ...) within each loan type.

Collection: `complaint_stats_monthly` · Filters: `{"date_from": "2016-02"}` · Rows: 11

```json
[
  {
    "$match": {
      "month_start": {
        "$gte": {
          "$date": "2016-02-01T00:00:00Z"
        }
      }
    }
  },
  {
    "$group": {
      "_id": {
        "group": {
          "$ifNull": [
            "$loan_type",
            "Missing"
          ]
        },
        "value": {
          "$ifNull": [
            "$submitted_via",
            "Missing"
          ]
        }
      },
      "complaints": {
        "$sum": "$complaint_count"
      }
    }
  },
  {
    "$group": {
      "_id": "$_id.group",
      "total": {
        "$sum": "$complaints"
      },
      "values": {
        "$push": {
          "value": "$_id.value",
          "complaints": "$complaints"
        }
      }
    }
  },
  {
    "$unwind": "$values"
  },
  {
    "$project": {
      "_id": 0,
      "loan_type": "$_id",
      "submitted_via": "$values.value",
      "complaints": "$values.complaints",
      "group_total": "$total",
      "share": {
        "$cond": [
          {
            "$gt": [
              "$total",
              0
            ]
          },
          {
            "$round": [
              {
                "$divide": [
                  "$values.complaints",
                  "$total"
                ]
              },
              4
            ]
          },
          null
        ]
      }
    }
  },
  {
    "$sort": {
      "loan_type": 1,
      "complaints": -1,
      "submitted_via": 1
    }
  }
]
```

| loan_type | submitted_via | complaints | group_total | share |
|---|---|---|---|---|
| Federal | Web | 83817 | 88844 | 0.9434 |
| Federal | Phone | 2347 | 88844 | 0.0264 |
| Federal | Referral | 1589 | 88844 | 0.0179 |
| Federal | Postal mail | 959 | 88844 | 0.0108 |
| Federal | Fax | 131 | 88844 | 0.0015 |


## q7_referral_interval_by_loan_type

Q7. Days from CFPB receipt to referral to the company, per loan type.

Collection: `complaints` · Filters: `{"date_from": "2016-02"}` · Rows: 2

```json
[
  {
    "$match": {
      "date_received": {
        "$gte": {
          "$date": "2016-02-01T00:00:00Z"
        }
      }
    }
  },
  {
    "$project": {
      "loan_type": 1,
      "days_to_company": 1,
      "valid_days": {
        "$cond": [
          {
            "$and": [
              {
                "$ne": [
                  {
                    "$ifNull": [
                      "$days_to_company",
                      null
                    ]
                  },
                  null
                ]
              },
              {
                "$gte": [
                  "$days_to_company",
                  0
                ]
              }
            ]
          },
          "$days_to_company",
          null
        ]
      }
    }
  },
  {
    "$group": {
      "_id": "$loan_type",
      "complaints": {
        "$sum": 1
      },
      "valid_intervals": {
        "$sum": {
          "$cond": [
            {
              "$and": [
                {
                  "$ne": [
                    {
                      "$ifNull": [
                        "$days_to_company",
                        null
                      ]
                    },
                    null
                  ]
                },
                {
                  "$gte": [
                    "$days_to_company",
                    0
                  ]
                }
              ]
            },
            1,
            0
          ]
        }
      },
      "negative_intervals": {
        "$sum": {
          "$cond": [
            {
              "$and": [
                {
                  "$ne": [
                    {
                      "$ifNull": [
                        "$days_to_company",
                        null
                      ]
                    },
                    null
                  ]
                },
                {
                  "$lt": [
                    "$days_to_company",
                    0
                  ]
                }
              ]
            },
            1,
            0
          ]
        }
      },
      "missing_intervals": {
        "$sum": {
          "$cond": [
            {
              "$ne": [
                {
                  "$ifNull": [
                    "$days_to_company",
                    null
                  ]
                },
                null
              ]
            },
            0,
            1
          ]
        }
      },
      "same_day": {
        "$sum": {
          "$cond": [
            {
              "$and": [
                {
                  "$and": [
                    {
                      "$ne": [
                        {
                          "$ifNull": [
                            "$days_to_company",
                            null
                          ]
                        },
                        null
                      ]
                    },
                    {
                      "$gte": [
                        "$days_to_company",
                        0
                      ]
                    }
                  ]
                },
                {
                  "$eq": [
                    "$days_to_company",
                    0
                  ]
                }
              ]
            },
            1,
            0
          ]
        }
      },
      "avg_days": {
        "$avg": "$valid_days"
      },
      "percentiles": {
        "$percentile": {
          "input": "$valid_days",
          "p": [
            0.5,
            0.9
          ],
          "method": "approximate"
        }
      },
      "max_days": {
        "$max": "$valid_days"
      }
    }
  },
  {
    "$project": {
      "_id": 0,
      "loan_type": "$_id",
      "complaints": 1,
      "valid_intervals": 1,
      "negative_intervals": 1,
      "missing_intervals": 1,
      "avg_days": {
        "$round": [
          "$avg_days",
          2
        ]
      },
      "median_days": {
        "$arrayElemAt": [
          "$percentiles",
          0
        ]
      },
      "p90_days": {
        "$arrayElemAt": [
          "$percentiles",
          1
        ]
      },
      "max_days": 1,
      "same_day_share": {
        "$cond": [
          {
            "$gt": [
              "$valid_intervals",
              0
            ]
          },
          {
            "$round": [
              {
                "$divide": [
                  "$same_day",
                  "$valid_intervals"
                ]
              },
              4
            ]
          },
          null
        ]
      }
    }
  },
  {
    "$sort": {
      "loan_type": 1
    }
  }
]
```

| complaints | valid_intervals | negative_intervals | missing_intervals | max_days | loan_type | avg_days | median_days | p90_days | same_day_share |
|---|---|---|---|---|---|---|---|---|---|
| 88844 | 88844 | 0 | 0 | 495 | Federal | 2.21 | 0.0 | 4.0 | 0.8427 |
| 33364 | 33364 | 0 | 0 | 258 | Private | 2.29 | 0.0 | 5.0 | 0.7849 |


## q8_companies_by_volume

Q8. Companies with the most published complaints, with timely rate and referral interval.

Collection: `complaints` · Filters: `{"date_from": "2016-02"}` · Rows: 10

```json
[
  {
    "$match": {
      "date_received": {
        "$gte": {
          "$date": "2016-02-01T00:00:00Z"
        }
      }
    }
  },
  {
    "$group": {
      "_id": {
        "$ifNull": [
          "$company",
          "Missing"
        ]
      },
      "complaints": {
        "$sum": 1
      },
      "federal": {
        "$sum": {
          "$cond": [
            {
              "$eq": [
                "$loan_type",
                "Federal"
              ]
            },
            1,
            0
          ]
        }
      },
      "private": {
        "$sum": {
          "$cond": [
            {
              "$eq": [
                "$loan_type",
                "Private"
              ]
            },
            1,
            0
          ]
        }
      },
      "timely_yes": {
        "$sum": {
          "$cond": [
            {
              "$eq": [
                "$timely_response",
                "Yes"
              ]
            },
            1,
            0
          ]
        }
      },
      "timely_no": {
        "$sum": {
          "$cond": [
            {
              "$eq": [
                "$timely_response",
                "No"
              ]
            },
            1,
            0
          ]
        }
      },
      "avg_days": {
        "$avg": {
          "$cond": [
            {
              "$and": [
                {
                  "$ne": [
                    {
                      "$ifNull": [
                        "$days_to_company",
                        null
                      ]
                    },
                    null
                  ]
                },
                {
                  "$gte": [
                    "$days_to_company",
                    0
                  ]
                }
              ]
            },
            "$days_to_company",
            null
          ]
        }
      }
    }
  },
  {
    "$sort": {
      "complaints": -1,
      "_id": 1
    }
  },
  {
    "$limit": 10
  },
  {
    "$project": {
      "_id": 0,
      "company": "$_id",
      "complaints": 1,
      "federal": 1,
      "private": 1,
      "timely_yes": 1,
      "timely_no": 1,
      "timely_rate": {
        "$cond": [
          {
            "$gt": [
              {
                "$add": [
                  "$timely_yes",
                  "$timely_no"
                ]
              },
              0
            ]
          },
          {
            "$round": [
              {
                "$divide": [
                  "$timely_yes",
                  {
                    "$add": [
                      "$timely_yes",
                      "$timely_no"
                    ]
                  }
                ]
              },
              4
            ]
          },
          null
        ]
      },
      "avg_days_to_company": {
        "$round": [
          "$avg_days",
          2
        ]
      }
    }
  }
]
```

| complaints | federal | private | timely_yes | timely_no | company | timely_rate | avg_days_to_company |
|---|---|---|---|---|---|---|---|
| 29545 | 16238 | 13307 | 29543 | 2 | Navient Solutions, LLC. | 0.9999 | 1.21 |
| 25218 | 22946 | 2272 | 16321 | 8897 | MOHELA | 0.6472 | 1.32 |
| 16701 | 14511 | 2190 | 16654 | 47 | Nelnet, Inc. | 0.9972 | 1.42 |
| 11543 | 9460 | 2083 | 11535 | 8 | AES/PHEAA | 0.9993 | 1.32 |
| 8157 | 7885 | 272 | 8157 | 0 | Maximus Federal Services, Inc. | 1.0 | 4.94 |

