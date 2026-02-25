import os
import sys
from pyspark.sql.functions import lit

# Add src to path if needed for local execution
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from src.utils import get_spark_session, load_config, get_load_date, read_csv, add_metadata, write_parquet

def ingest_bronze():
    config = load_config()
    spark = get_spark_session("Bronze_Ingestion")
    load_date = get_load_date(config)
    
    raw_path = config['paths']['raw']
    lake_path = config['paths']['lake']
    
    # List of tables to ingest
    tables = ['customers', 'accounts', 'transactions']
    
    for table in tables:
        csv_file = f"{table}.csv"
        input_path = os.path.join(raw_path, csv_file)
        
        if os.path.exists(input_path):
            print(f"Ingesting {table} to Bronze...")
            df = read_csv(spark, input_path)
            
            # Add metadata
            df_bronze = add_metadata(df, load_date, csv_file)
            
            # Output path: lake/bronze/<table>/load_date=YYYY-MM-DD/
            output_path = os.path.join(lake_path, "bronze", table)
            
            # Note: utils.write_parquet uses overwrite mode, but for partition discovery 
            # we want to write into the specific load_date partition.
            # Spark handles partition directories automatically if we include load_date in partitionBy.
            write_parquet(df_bronze, output_path, partition_by="load_date")
            print(f"Successfully ingested {table} to {output_path}")
        else:
            print(f"Warning: {input_path} not found.")

if __name__ == "__main__":
    ingest_bronze()