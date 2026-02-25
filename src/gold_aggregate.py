import os
import sys
from pyspark.sql.functions import col, sum as _sum, count, countDistinct

# Add src to path if needed for local execution
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from src.utils import get_spark_session, load_config, get_load_date, write_parquet

def aggregate_gold():
    config = load_config()
    spark = get_spark_session("Gold_Aggregation")
    load_date = get_load_date(config)
    
    lake_path = config['paths']['lake']
    
    silver_path = os.path.join(lake_path, "silver", "transactions")
    if not os.path.exists(silver_path):
        print(f"Error: Silver path {silver_path} does not exist.")
        return
        
    print(f"Aggregating Gold: gold_daily_customer_spend for load_date {load_date}...")
    
    # Read transactions for the current load_date
    df_silver = spark.read.parquet(silver_path).filter(col("load_date") == load_date)
    
    # Aggregate: date, customer_id
    # Metrics: total_amount, txn_count, distinct_accounts
    df_gold = df_silver.groupBy("txn_date", "customer_id") \
        .agg(
            _sum("amount").alias("total_amount"),
            count("transaction_id").alias("txn_count"),
            countDistinct("account_id").alias("distinct_accounts")
        ) \
        .withColumnRenamed("txn_date", "date")
    
    output_path = os.path.join(lake_path, "gold", "gold_daily_customer_spend")
    
    write_parquet(df_gold, output_path, partition_by="date")
    print(f"Successfully generated Gold aggregate at {output_path}")

if __name__ == "__main__":
    aggregate_gold()