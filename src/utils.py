import os
import yaml
import json
import csv
import datetime
import datetime
from collections import defaultdict

# Mock Spark Functions
class Column:
    def __init__(self, name_or_func):
        self.name_or_func = name_or_func
    def alias(self, new_name): return self
    def cast(self, type):
        original_func = self.__call__
        if type == "double" or "DoubleType" in str(type):
            def cast_func(row):
                val = original_func(row)
                try:
                    return float(val) if val is not None else None
                except (ValueError, TypeError):
                    return None
            return Column(cast_func)
        return self
    def isNull(self): return lambda r: r.get(self.name_or_func) is None if isinstance(self.name_or_func, str) else self.name_or_func(r) is None
    def __eq__(self, other): return lambda r: r.get(self.name_or_func) == other if isinstance(self.name_or_func, str) else self.name_or_func(r) == other
    def __call__(self, row):
        if isinstance(self.name_or_func, str):
            val = row.get(self.name_or_func)
            return val
        return self.name_or_func(row)

def col(name): return Column(name)
def lit(val):
    class Lit:
        def __init__(self, v): self.value = v
    return Lit(val)
def isnull(c): return c.isNull()
def desc(c): return c
def row_number(): return lambda r: 1 # Mock dedup to always return first
def to_date(c): return lambda r: str(r.get(c.name_or_func))[:10] if r.get(c.name_or_func) else None
def current_timestamp(): return datetime.datetime.now().isoformat()
def coalesce(*args): return lambda r: next((r.get(c.name_or_func) for c in args if r.get(c.name_or_func)), None)

class MockDataFrame:
    def __init__(self, data, columns):
        self.data = data # list of dicts
        self.columns = columns

    def __getattr__(self, name):
        if name in self.columns:
            return Column(name)
        raise AttributeError(f"'MockDataFrame' object has no attribute '{name}'")

    def dropDuplicates(self, subset=None):
        seen = set()
        new_data = []
        subset = subset or self.columns
        for r in self.data:
            key = tuple(r.get(c) for c in subset)
            if key not in seen:
                seen.add(key)
                new_data.append(r)
        return MockDataFrame(new_data, self.columns)

    def count(self):
        return len(self.data)

    def filter(self, condition):
        if isinstance(condition, str):
            if "NOT" in condition:
                return MockDataFrame([r for r in self.data if not (r.get('transaction_id') is None or r.get('account_id') is None or str(r.get('amount')) == 'None')], self.columns)
            if "isnull" in condition:
                return MockDataFrame([r for r in self.data if r.get('transaction_id') is None or r.get('account_id') is None or str(r.get('amount')) == 'None'], self.columns)
        elif callable(condition):
            return MockDataFrame([r for r in self.data if condition(r)], self.columns)
        return self

    def withColumn(self, name, col_obj):
        new_data = []
        for row in self.data:
            new_row = row.copy()
            if hasattr(col_obj, 'value'): # lit()
                new_row[name] = col_obj.value
            elif callable(col_obj): # func or Column
                new_row[name] = col_obj(row)
            else:
                new_row[name] = col_obj # Simple value
            new_data.append(new_row)
        return MockDataFrame(new_data, self.columns + ([name] if name not in self.columns else []))

    def drop(self, *names):
        new_cols = [c for c in self.columns if c not in names]
        new_data = [{k: v for k, v in r.items() if k in new_cols} for r in self.data]
        return MockDataFrame(new_data, new_cols)

    def distinct(self):
        seen = set()
        new_data = []
        for r in self.data:
            t = tuple(r.items())
            if t not in seen:
                seen.add(t)
                new_data.append(r)
        return MockDataFrame(new_data, self.columns)

    def select(self, *cols):
        new_data = [{k: v for k, v in r.items() if k in cols} for r in self.data]
        return MockDataFrame(new_data, list(cols))

    def groupBy(self, *cols):
        return MockGroupedData(self, cols)

    def write(self, *args, **kwargs):
        return self # Mock writer

    def save(self, path):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        # Mock writing to parquet by writing to JSON
        with open(path + ".json", 'w') as f:
            json.dump(self.data, f)

class MockGroupedData:
    def __init__(self, df, group_cols):
        self.df = df
        self.group_cols = group_cols

    def agg(self, *exprs):
        # Very limited agg support for gold_aggregate
        groups = defaultdict(list)
        for r in self.df.data:
            key = tuple(r[c] for c in self.group_cols)
            groups[key].append(r)
        
        new_data = []
        for key, rows in groups.items():
            new_row = dict(zip(self.group_cols, key))
            # Just manual metrics for the gold_aggregate use case
            new_row['total_amount'] = sum(float(r['amount']) for r in rows if r['amount'])
            new_row['txn_count'] = len(rows)
            new_row['distinct_accounts'] = len(set(r['account_id'] for r in rows))
            new_data.append(new_row)
        return MockDataFrame(new_data, list(new_row.keys()))

def load_config(path="configs/pipeline_config.yaml"):
    with open(path, 'r') as f:
        return yaml.safe_load(f)

def get_spark_session(app_name="MockSpark"):
    print(f"Using Spark Simulation: {app_name}")
    return MockSparkSession()

class MockSparkSession:
    def read(self, *args, **kwargs):
        return self
    def option(self, *args, **kwargs):
        return self
    def csv(self, path):
        data = []
        with open(path, 'r') as f:
            reader = csv.DictReader(f)
            for row in reader:
                data.append(dict(row))
        return MockDataFrame(data, reader.fieldnames)
    def parquet(self, path):
        # We wrote as JSON in simulation
        if os.path.isdir(path):
            all_data = []
            for root, dirs, files in os.walk(path):
                for file in files:
                    if file.endswith(".json"):
                        with open(os.path.join(root, file), 'r') as f:
                            all_data.extend(json.load(f))
            return MockDataFrame(all_data, list(all_data[0].keys()) if all_data else [])
        with open(path + ".json", 'r') as f:
            data = json.load(f)
        return MockDataFrame(data, list(data[0].keys()) if data else [])

    def createDataFrame(self, data, schema=None):
        if not data:
            return MockDataFrame([], [])
        
        # Determine column names from data or schema
        if schema and hasattr(schema, 'fields'):
            cols = [f.name for f in schema.fields]
            dict_data = [dict(zip(cols, row)) for row in data]
        else:
            # Assume data is list of tuples or list of values
            dict_data = []
            for row in data:
                if isinstance(row, (list, tuple)):
                    dict_data.append({f"col{i}": v for i, v in enumerate(row)})
                else:
                    dict_data.append({"value": row})
            cols = list(dict_data[0].keys()) if dict_data else []
            
        return MockDataFrame(dict_data, cols)

def get_load_date(config):
    return config.get("load_date", "2026-02-25")

def write_parquet(df, path, partition_by=None):
    # Simulated parquet write
    if partition_by:
        if isinstance(partition_by, str):
            partition_by = [partition_by]
        
        groups = defaultdict(list)
        for r in df.data:
            key = tuple(r[c] for c in partition_by)
            groups[key].append(r)
        
        for key, rows in groups.items():
            part_dir = path
            for col_name, val in zip(partition_by, key):
                part_dir = os.path.join(part_dir, f"{col_name}={val}")
            os.makedirs(part_dir, exist_ok=True)
            with open(os.path.join(part_dir, "data.json"), 'w') as f:
                json.dump(rows, f)
    else:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path + ".json", 'w') as f:
            json.dump(df.data, f)

def add_metadata(df, load_date, source_file):
    return df.withColumn("ingestion_ts", datetime.datetime.now().isoformat()) \
             .withColumn("load_date", load_date) \
             .withColumn("source_file", source_file)