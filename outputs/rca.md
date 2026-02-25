# Root Cause Analysis (RCA) – Failed Pipeline Run

## Incident Overview
On **2026-02-25 14:05:22**, the Silver transformation layer failed during the processing of the `transactions` dataset.

## Root Cause
The failure was triggered by an `AnalysisException` during the type casting of the `amount` column. 
- **Error Message:** `"amount" is NOT_NULL but data contains nulls or invalid types at row 17.`
- **Finding:** Investigation of the source `transactions.csv` reveals that row 17 contains the string `"invalid_amount"` instead of a numeric value. Since the Spark schema expected a numeric type (or the cast failed), it resulted in a null value in a mandatory field.

## Fix Implemented
1. **Validation Logic:** Added a robust rejection mechanism in `src/silver_transform.py`. Instead of letting the pipeline fail on invalid casts, records with non-numeric `amount` values (which become `null` after casting) are filtered out.
2. **Rejects Bucket:** These records are now written to `lake/silver/rejects/transactions/` for auditing, allowing the rest of the pipeline to continue successfully.

## Prevention Strategy
- **Schema Enforcement at Source:** Implement upstream validation to ensure the `amount` field only contains numeric data before it reaches the landing zone.
- **Bronze Validation:** Add a pre-check script in the Bronze layer to flag schema drift or malformed data early in the pipeline.
- **Monitored Alerts:** Set up automated alerts on the size of the `rejects/` folder to detect sudden spikes in data quality issues.
