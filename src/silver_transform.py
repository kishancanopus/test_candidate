import os
import sys
from pyspark.sql.functions import col, to_date, row_number, coalesce, desc, isnull
from pyspark.sql.window import Window
from pyspark.sql.types import DoubleType, TimestampType

# Add src to path if needed for local execution
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from src.utils import get_spark_session, load_config, get_load_date, write_parquet

def transform_silver():
    config = load_config()
    spark = get_spark_session("Silver_Transformation")
    load_date = get_load_date(config)
    
    lake_path = config['paths']['lake']
    mandatory_fields = config.get('mandatory_fields', {})
    
    tables = ['customers', 'accounts', 'transactions']
    
    for table in tables:
        bronze_path = os.path.join(lake_path, "bronze", table)
        if not os.path.exists(bronze_path):
            print(f"Warning: Bronze path {bronze_path} does not exist. Skipping {table}.")
            continue
            
        print(f"Transforming {table} to Silver...")
        df = spark.read.parquet(bronze_path).filter(col("load_date") == load_date)
        
        # 1. Type Standardization
        if table == 'transactions':
            df = df.withColumn("transaction_time", col("transaction_time").cast(TimestampType())) \
                   .withColumn("amount", col("amount").cast(DoubleType())) \
                   .withColumn("updated_at", col("updated_at").cast(TimestampType()))
        elif table == 'customers':
            df = df.withColumn("created_at", col("created_at").cast(TimestampType()))
        elif table == 'accounts':
            df = df.withColumn("balance", col("balance").cast(DoubleType())) \
                   .withColumn("opened_at", col("opened_at").cast(TimestampType()))

        # 2. Mandatory Field Validation (Rejects logic)
        table_mandatory = mandatory_fields.get(table, [])
        if table_mandatory:
            # Build filter condition for nulls in mandatory fields
            null_cond = " OR ".join([f"isnull({f})" for f in table_mandatory])
            # For amount, also check for NaN/parsing failures
            if "amount" in table_mandatory:
                null_cond += " OR isnan(amount)"
            
            df_rejects = df.filter(null_cond)
            df_clean = df.filter(f"NOT ({null_cond})")
            
            if df_rejects.count() > 0:
                rejects_path = os.path.join(lake_path, "silver", "rejects", table)
                write_parquet(df_rejects, rejects_path, partition_by="load_date")
                print(f"Found {df_rejects.count()} rejects for {table}. Written to {rejects_path}")
            
            df = df_clean
        
        # 3. Deduplication (Transactions specifically)
        if table == 'transactions':
            # Deduplicate by transaction_id, keep latest by updated_at, fallback ingestion_ts
            window_spec = Window.partitionBy("transaction_id").orderBy(desc("updated_at"), desc("ingestion_ts"))
            df = df.withColumn("rn", row_number().over(window_spec)) \
                   .filter(col("rn") == 1) \
                   .drop("rn")
            
            # 4. Partitioning for Gold (txn_date)
            df = df.withColumn("txn_date", to_date(col("transaction_time")))
            
        # Write to Silver
        silver_output_path = os.path.join(lake_path, "silver", table)
        partition_cols = ["txn_date", "load_date"] if table == "transactions" else ["load_date"]
        
        write_parquet(df, silver_output_path, partition_by=partition_cols)
        print(f"Successfully transformed {table} to {silver_output_path}")

if __name__ == "__main__":
    transform_silver()