-- Athena DDL for Data Engineering System Test

-- Bronze Transactions
CREATE EXTERNAL TABLE IF NOT EXISTS bronze_transactions (
    transaction_id STRING,
    account_id STRING,
    customer_id STRING,
    transaction_time STRING,
    amount STRING,
    currency STRING,
    updated_at STRING,
    extra_col STRING,
    ingestion_ts TIMESTAMP,
    source_file STRING
)
PARTITIONED BY (load_date STRING)
STORED AS PARQUET
LOCATION 's3://your-bucket/lake/bronze/transactions/';

MSCK REPAIR TABLE bronze_transactions;

-- Silver Transactions
CREATE EXTERNAL TABLE IF NOT EXISTS silver_transactions (
    transaction_id STRING,
    account_id STRING,
    customer_id STRING,
    transaction_time TIMESTAMP,
    amount DOUBLE,
    currency STRING,
    updated_at TIMESTAMP,
    extra_col STRING,
    ingestion_ts TIMESTAMP,
    source_file STRING
)
PARTITIONED BY (txn_date DATE, load_date STRING)
STORED AS PARQUET
LOCATION 's3://your-bucket/lake/silver/transactions/';

MSCK REPAIR TABLE silver_transactions;

-- Gold Daily Customer Spend
CREATE EXTERNAL TABLE IF NOT EXISTS gold_daily_customer_spend (
    customer_id STRING,
    total_amount DOUBLE,
    txn_count BIGINT,
    distinct_accounts BIGINT
)
PARTITIONED BY (date DATE)
STORED AS PARQUET
LOCATION 's3://your-bucket/lake/gold/gold_daily_customer_spend/';

MSCK REPAIR TABLE gold_daily_customer_spend;
