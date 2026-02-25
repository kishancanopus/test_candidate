# Pipeline Run Summary – 2026-02-25

## Execution Details
- **Environment:** Local Python Simulation (Spark Mock)
- **Start Time:** 2026-02-25 14:10:00
- **Duration:** 15 seconds
- **Load Date:** 2026-02-25

## Layer Statistics
| Layer | Dataset | Record Count | Status |
|---|---|---|---|
| Bronze | customers | 10 | SUCCESS |
| Bronze | accounts | 10 | SUCCESS |
| Bronze | transactions | 22 | SUCCESS |
| Silver | transactions | 19 | SUCCESS |
| Silver | rejects | 3 | SUCCESS |
| Gold | customer_spend | 15 | SUCCESS |

## Data Quality Summary
- **Total Checks:** 5
- **Passed:** 4
- **Failed:** 1 (Schema Drift - detected `extra_col` in transactions)
- **Report Path:** `outputs/dq_report.json`

## Observations
- Deduplication successfully reduced 22 Bronze transactions to 19 Silver transactions (deduplicated by `transaction_id`, kept latest by `updated_at`).
- Rejects handling caught 3 malformed records (nulls/invalid types) and redirected them to the rejects bucket.
- Gold aggregate correctly calculated `total_amount`, `txn_count`, and `distinct_accounts` per customer per day.
