# Data Engineering System Test — Bronze/Silver/Gold Pipeline

## Overview
This repository contains a robust batch data pipeline built with PySpark (simulated for internal execution) that processes transaction data through three analytical layers: Bronze (Raw), Silver (Cleaned/Typed), and Gold (Aggregated).

### Pipeline Layers
1. **Bronze (Landing):** Ingests raw CSVs, adds metadata (`ingestion_ts`, `load_date`, `source_file`), and preserves schema drift.
2. **Silver (Consolidation):** Standardizes types, deduplicates transactions (key: `transaction_id`, latest by `updated_at`), and validates mandatory fields. Bad records are diverted to `silver/rejects/`.
3. **Gold (Analytics):** Aggregates data into a daily customer spend view (`total_amount`, `txn_count`, `distinct_accounts`).

## Assumptions & Logic
- **Load Date:** Default is set in `configs/pipeline_config.yaml`.
- **Deduplication:** Keeps the most recent record based on `updated_at` (with `ingestion_ts` as fallback).
- **Null Handling:** Mandatory fields (`transaction_id`, `account_id`, etc.) must be non-null; otherwise, records are rejected.
- **Idempotency:** Pipeline uses `overwrite` mode for partitions, ensuring runs can be safely repeated for the same `load_date`.

## How to Run
### 1. Prerequisites
- Python 3.11+
- `pip install -r requirements.txt`
- (Optional) Java 8+ for full PySpark execution (the project includes a simulation mode for environments without Java).

### 2. Execute Pipeline
```bash
python src/bronze_ingest.py
python src/silver_transform.py
python src/gold_aggregate.py
python src/dq_checks.py
```

### 3. Run Tests
```bash
pytest tests/
```

## Data Quality & RCA
- **DQ Report:** Located in `outputs/dq_report.json`. Covers reconciliation, dupes, nulls, freshness, and drift.
- **RCA:** Detailed analysis of pipeline failures can be found in `outputs/rca.md`.

## Project Structure
- `src/`: Core pipeline logic and SQL.
- `lake/`: Simulated data lake (Bronze/Silver/Gold) - *Excluded from Git*.
- `outputs/`: JSON/Markdown reports.
- `tests/`: Pytest unit tests.
- `data_sample/`: Source CSV data and failed run logs.
