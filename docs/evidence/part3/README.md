# Part 3 (MongoDB serving layer) evidence

Generated 2026-11-29 15:26 UTC by `python -m database.export_evidence` from the serving database.

## Reconciliation at the latest load

| Measure | Value |
|---|---:|
| Part 2 `retained_count` | 137,169 |
| Parquet rows read | 137,169 |
| Documents in `complaints` | 137,169 |
| Total of `complaint_count` in `complaint_stats_monthly` | 137,169 |
| Documents in `complaint_stats_monthly` | 46,893 |
| Latest load run | `20261128T202509Z-cc6051f2` (pass) |
| Load source | `data\curated\cfpb` |
| Complaints by source | historical: 137,082, incremental_api: 87 |
| Load runs recorded / reruns with 0 inserted and 0 updated | 6 / 4 |
| Latest complaint date | 2026-11-24 |
| Part 2 quality status | warning (suspicious_records_present) |

## Files

| File | Content |
|---|---|
| `01_collections_indexes.json` | Collections, document counts, indexes, `$jsonSchema` validator |
| `02_data_dictionary.md` | Complaint document fields, BSON types, coverage and examples |
| `03_issue_group_mapping.md` | Category mapping: CFPB issue label → `issue_group`, with counts |
| `04_sample_documents.json` | Sample curated complaints (historical and API), aggregate documents, latest load run |
| `05_load_history.json` | Every load run: source, counts (inserted/updated/unchanged/pruned), checks |
| `06_query_examples.md` | Every aggregation query: purpose, collection, pipeline, first rows |
| `07_query_results.json` | Full results of every query and the freshness/completeness indicator |
| `08_index_benchmark.md` / `.json` | Before/after index measurement |

Interpretation notes: counts are published CFPB complaints, not all borrowers; company figures are descriptive, not a quality ranking; the referral interval is not the company's resolution time.
