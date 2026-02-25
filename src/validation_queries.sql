-- Validation Queries for Data Engineering Pipeline

-- 1. Row count by partition for Transactions (Bronze vs Silver)
SELECT 
    'bronze' as layer, load_date, count(*) as count 
FROM bronze_transactions 
GROUP BY load_date
UNION ALL
SELECT 
    'silver' as layer, load_date, count(*) as count 
FROM silver_transactions 
GROUP BY load_date;

-- 2. Check for nulls in mandatory fields (Silver)
SELECT 
    count(*) as null_count
FROM silver_transactions
WHERE transaction_id IS NULL 
   OR account_id IS NULL 
   OR customer_id IS NULL 
   OR amount IS NULL;

-- 3. Verify total spend by customer for a specific date (Gold)
SELECT 
    date, 
    customer_id, 
    total_amount, 
    txn_count
FROM gold_daily_customer_spend
WHERE date = CAST('2026-02-25' AS DATE)
ORDER BY total_amount DESC;

-- 4. Check for duplicates in Silver (should be 0)
SELECT 
    transaction_id, count(*)
FROM silver_transactions
GROUP BY transaction_id
HAVING count(*) > 1;
