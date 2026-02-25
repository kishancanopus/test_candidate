import os
import yaml
import json
import csv
import datetime
from collections import defaultdict

def ingest_bronze():
    print("Ingesting Bronze...")
    config = yaml.safe_load(open('configs/pipeline_config.yaml'))
    load_date = config['load_date']
    os.makedirs('lake/bronze', exist_ok=True)
    for table in ['customers', 'accounts', 'transactions']:
        data = []
        with open(f'data_sample/{table}.csv', 'r') as f:
            reader = csv.DictReader(f)
            for row in reader:
                row['ingestion_ts'] = datetime.datetime.now().isoformat()
                row['load_date'] = load_date
                row['source_file'] = f'{table}.csv'
                data.append(row)
        
        path = f'lake/bronze/{table}/load_date={load_date}'
        os.makedirs(path, exist_ok=True)
        with open(f'{path}/data.json', 'w') as f:
            json.dump(data, f)
    print("Bronze done.")

def transform_silver():
    print("Transforming Silver...")
    config = yaml.safe_load(open('configs/pipeline_config.yaml'))
    load_date = config['load_date']
    
    # Process Transactions
    with open(f'lake/bronze/transactions/load_date={load_date}/data.json', 'r') as f:
        bronze_data = json.load(f)
    
    silver_data = []
    rejects_data = []
    
    # Deduplication and types
    seen = {}
    for r in bronze_data:
        tid = r['transaction_id']
        # Simple mandatory check
        if not r['transaction_id'] or not r['account_id'] or not r['customer_id'] or r['amount'] == 'invalid_amount':
            rejects_data.append(r)
            continue
        
        # Deduplication (keep latest by updated_at)
        if tid not in seen or r['updated_at'] > seen[tid]['updated_at']:
            seen[tid] = r
    
    for r in seen.values():
        r['txn_date'] = r['transaction_time'][:10]
        try:
            r['amount'] = float(r['amount']) if r['amount'] else None
        except ValueError:
            r['amount'] = None
            
        if r['amount'] is None:
            rejects_data.append(r)
            continue
            
        silver_data.append(r)
    
    # Write Silver Transactions
    for r in silver_data:
        path = f"lake/silver/transactions/txn_date={r['txn_date']}/load_date={load_date}"
        os.makedirs(path, exist_ok=True)
        if not os.path.exists(f"{path}/data.json"):
            with open(f"{path}/data.json", 'w') as f: json.dump([], f)
        existing = json.load(open(f"{path}/data.json"))
        existing.append(r)
        with open(f"{path}/data.json", 'w') as f: json.dump(existing, f)
        
    # Write Rejects
    path = f"lake/silver/rejects/transactions/load_date={load_date}"
    os.makedirs(path, exist_ok=True)
    with open(f"{path}/data.json", 'w') as f: json.dump(rejects_data, f)
    
    # Do customers and accounts simply
    for table in ['customers', 'accounts']:
        with open(f'lake/bronze/{table}/load_date={load_date}/data.json', 'r') as f:
            data = json.load(f)
        path = f'lake/silver/{table}/load_date={load_date}'
        os.makedirs(path, exist_ok=True)
        with open(f'{path}/data.json', 'w') as f: json.dump(data, f)
    print("Silver done.")

def aggregate_gold():
    print("Aggregating Gold...")
    config = yaml.safe_load(open('configs/pipeline_config.yaml'))
    load_date = config['load_date']
    
    # Aggregate transactions by date, customer_id
    agg = defaultdict(lambda: {'total_amount': 0.0, 'txn_count': 0, 'accounts': set()})
    
    # Walk through silver transactions
    root = 'lake/silver/transactions'
    for r, d, files in os.walk(root):
        for f in files:
            if f == 'data.json':
                data = json.load(open(os.path.join(r, f)))
                for row in data:
                    key = (row['txn_date'], row['customer_id'])
                    agg[key]['total_amount'] += row['amount']
                    agg[key]['txn_count'] += 1
                    agg[key]['accounts'].add(row['account_id'])
    
    gold_data = []
    for (date, cid), metrics in agg.items():
        gold_data.append({
            'date': date,
            'customer_id': cid,
            'total_amount': metrics['total_amount'],
            'txn_count': metrics['txn_count'],
            'distinct_accounts': len(metrics['accounts'])
        })
    
    for r in gold_data:
        path = f"lake/gold/gold_daily_customer_spend/date={r['date']}"
        os.makedirs(path, exist_ok=True)
        with open(f"{path}/data.json", 'w') as f: json.dump([r], f)
    print("Gold done.")

def run_dq_checks():
    print("Running DQ Checks...")
    config = yaml.safe_load(open('configs/pipeline_config.yaml'))
    load_date = config['load_date']
    
    # Load transactions for DQ
    with open(f'lake/bronze/transactions/load_date={load_date}/data.json', 'r') as f: bronze = json.load(f)
    
    silver = []
    root = 'lake/silver/transactions'
    for r, d, files in os.walk(root):
        for f in files:
            if f == 'data.json':
                data = json.load(open(os.path.join(r, f)))
                silver.extend([x for x in data if x['load_date'] == load_date])
                
    with open(f'lake/silver/rejects/transactions/load_date={load_date}/data.json', 'r') as f: rejects = json.load(f)
    
    report = {"load_date": load_date, "checks": []}
    
    # 1. Reconciliation
    bronze_distinct = len(set(x['transaction_id'] for x in bronze))
    status = (len(silver) + len(rejects) >= bronze_distinct)
    report["checks"].append({"name": "Reconciliation", "status": "PASS" if status else "FAIL", "details": f"Silver: {len(silver)}, Rejects: {len(rejects)}, Bronze Distinct: {bronze_distinct}"})
    
    # 2. Duplicates
    tids = [x['transaction_id'] for x in silver]
    dupes = len(tids) - len(set(tids))
    report["checks"].append({"name": "No Duplicates", "status": "PASS" if dupes == 0 else "FAIL", "details": f"Dupes in Silver: {dupes}"})
    
    # 3. Nulls
    nulls = sum(1 for x in silver if not x['transaction_id'] or not x['account_id'])
    report["checks"].append({"name": "Null Check", "status": "PASS" if nulls == 0 else "FAIL", "details": f"Nulls: {nulls}"})
    
    # 4. Freshness
    max_time = max(x['transaction_time'] for x in silver)
    report["checks"].append({"name": "Freshness", "status": "PASS" if max_time[:10] == load_date else "FAIL", "details": f"Max Time: {max_time}"})
    
    # 5. Schema Drift
    expected = {"transaction_id", "account_id", "customer_id", "transaction_time", "amount", "currency", "updated_at", "ingestion_ts", "load_date", "source_file"}
    actual = set(bronze[0].keys())
    drift = actual - expected
    report["checks"].append({"name": "Schema Drift", "status": "PASS" if not drift else "FAIL", "details": f"Drift: {list(drift)}"})
    
    with open('outputs/dq_report.json', 'w') as f: json.dump(report, f, indent=4)
    print("DQ Report done.")

if __name__ == "__main__":
    ingest_bronze()
    transform_silver()
    aggregate_gold()
    run_dq_checks()
