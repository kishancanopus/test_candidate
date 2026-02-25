import pytest
import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

# Add src to path
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from src.utils import get_spark_session

@pytest.fixture(scope="session")
def spark():
    return get_spark_session("Test_DQ_Simulation")

def test_null_check(spark):
    schema = StructType([
        StructField("transaction_id", StringType(), True),
        StructField("amount", DoubleType(), True)
    ])
    
    # Data with nulls
    data = [("T1", 100.0), ("T2", None)]
    df = spark.createDataFrame(data, schema)
    
    # Simple check: count nulls
    null_count = df.filter(df.amount.isNull()).count()
    assert null_count == 1

def test_duplicate_check(spark):
    schema = StructType([
        StructField("transaction_id", StringType(), True)
    ])
    
    # Data with duplicates
    data = [("T1",), ("T1",), ("T2",)]
    df = spark.createDataFrame(data, schema)
    
    # De-duplicate
    df_clean = df.dropDuplicates(["transaction_id"])
    assert df_clean.count() == 2

def test_schema_drift_detection():
    expected = {"id", "name", "date"}
    actual = {"id", "name", "date", "extra_col"}
    
    drift = actual - expected
    assert drift == {"extra_col"}

def test_amount_casting(spark):
    schema = StructType([
        StructField("amount_str", StringType(), True)
    ])
    data = [("100.50",), ("invalid",)]
    df = spark.createDataFrame(data, schema)
    
    from src.utils import col
    df_cast = df.withColumn("amount", col("amount_str").cast("double"))
    
    results = df_cast.data
    assert results[0]['amount'] == 100.50
    assert results[1]['amount'] is None
