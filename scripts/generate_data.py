"""
Deterministic synthetic data generator for Scenario 5 (Warehouse Dispatch) of the Data Engineering Assignment.
Generates:
    - data/source/warehouses.csv
    - data/source/dispatches_YYYY-MM-DD.csv (30 days, Nov 2026, ~1000+ rows/day)
Run from repo root:
    py -3.11 scripts/generate_data.py
"""
import os
import random
from datetime import date, timedelta
import numpy as np
import pandas as pd
import psycopg2
from dotenv import load_dotenv
from faker import Faker
from psycopg2.extras import execute_values

load_dotenv()
# Fixed seeds for full reproducibility
SEED = 42
random.seed(SEED)
np.random.seed(SEED)
fake = Faker()
Faker.seed(SEED)

OUT_DIR = os.path.join("data","source")
os.makedirs(OUT_DIR, exist_ok = True)

START_DATE = date(2026,11,1)
NUMS_DAYS = 30
ROWS_PER_DAY = 1000

WAREHOUSES = [
    {"warehouse_id":"WH-01","warehouse_name":"Amman Central Hub","city":"Amman","region":"Central"},
    {"warehouse_id":"WH-02","warehouse_name":"Zarqa Industrial Depot","city":"Zarqa","region":"Central"},
    {"warehouse_id":"WH-03","warehouse_name":"Irbid North Warehouse","city":"Irbid","region":"North"},
    {"warehouse_id":"WH-04","warehouse_name":"Aqaba Port Fulfillment","city":"Aqaba","region":"South"},
    {"warehouse_id":"WH-05","warehouse_name":"Salt Regional Station","city":"Salt","region":"Central"},
]
VALID_WAREHOUSE_IDS = [w["warehouse_id"] for w in WAREHOUSES]
WAREHOUSE_PROBS = np.array([0.32,0.24,0.18,0.16,0.10])

PRODUCTS_BY_CATEGORY = {
    "Electronics": ["PRD-101","PRD-106","PRD-110","PRD-111","PRD-112"],
    "Packaging": ["PRD-102","PRD-104","PRD-113","PRD-114","PRD-115"],
    "Hardware": ["PRD-103","PRD-105","PRD-109","PRD-116","PRD-117"],
    "Cold Storage": ["PRD-107","PRD-108","PRD-118","PRD-119","PRD-120"],
    "Safety & PPE": ["PRD-121","PRD-122","PRD-123","PRD-124","PRD-125"],
    "Material Handling": ["PRD-126","PRD-127","PRD-128","PRD-129","PRD-130"],
    "Electrical & Maintenance": ["PRD-131","PRD-132","PRD-133","PRD-134","PRD-135"],
    "Janitorial & Facility": ["PRD-136","PRD-137","PRD-138","PRD-139","PRD-140"],
}
CATEGORY_WEIGHTS = {
    "Packaging": 0.24,
    "Safety & PPE": 0.16,
    "Janitorial & Facility": 0.14,
    "Hardware":0.13,
    "Cold Storage":0.10,
    "Electronics":0.09,
    "Electrical & Maintenance":0.08,
    "Material Handling": 0.06,
}

VALID_PRODUCT_IDS = []
_raw_probs = []
for category, sku_list in PRODUCTS_BY_CATEGORY.items():
    per_sku = CATEGORY_WEIGHTS[category] / len(sku_list)
    for sku in sku_list:
        VALID_PRODUCT_IDS.append(sku)
        _raw_probs.append(per_sku)
PRODUCT_PROBS = np.array(_raw_probs, dtype = float)
PRODUCT_PROBS = PRODUCT_PROBS / PRODUCT_PROBS.sum()

QTY_WORDS = {
    1:"one", 2:"two", 3:"three", 4:"four", 5:"five",
    6:"six", 7:"seven", 8: "eight", 9: "nine", 10:"ten",
    12:"twelve", 15:"fifteen", 20 : "twenty",
}

def generate_warehouses():
    df = pd.DataFrame(WAREHOUSES)
    path = os.path.join(OUT_DIR, "warehouses.csv")
    df.to_csv(path,index = False)
    print(f"Wrote {len(df)} rows -> {path}")
    return df
    
def generate_daily_dispatches() -> pd.DataFrame:
    all_frames = []
    total_rows = 0
    for day_idx in range(NUMS_DAYS):
        bdate = START_DATE + timedelta(days=day_idx)
        date_str = bdate.isoformat()
        
        #350-400 distinct shipments per day spread across 1000 lines
        n_shipments = ROWS_PER_DAY // 2
        dispatch_ids = [f"DSP-{bdate.strftime('%Y%m%d')}-{i:04d}" for i in range(1, n_shipments + 1)]
        # Guarantee multi-line shipments for accurate distinct dispatch_id testing
        assigned_dispatches = np.random.choice(dispatch_ids, size = ROWS_PER_DAY, replace = True)
        
        # Assign status at shipment level (Completed ~82%, Cancelled ~12%, Pending ~6%)
        statuses_by_dsp = {
            d: np.random.choice(["Completed","Cancelled","Pending"], p = [0.82,0.12,0.06])
            for d in dispatch_ids
        }
        # Consistent warehouse & planned date per shipment
        wh_by_dsp = {d: np.random.choice(VALID_WAREHOUSE_IDS, p = WAREHOUSE_PROBS) for d in dispatch_ids}
        delay_by_dsp = {d: int(np.random.choice([-1,0,0,0,1,2,3], p = [0.10,0.35,0.15,0.15,0.10,0.10,0.05])) for d in dispatch_ids}
        
        rows = []
        for idx in range(ROWS_PER_DAY):
            dsp_id = assigned_dispatches[idx]
            line_id = f"LN-{bdate.strftime('%Y%m%d')}-{idx + 1:05d}"
            wh_id = wh_by_dsp[dsp_id]
            prd_id = str(np.random.choice(VALID_PRODUCT_IDS, p = PRODUCT_PROBS))
            qty = int(np.random.randint(1,25))
            status = statuses_by_dsp[dsp_id]
            
            planned_date = bdate
            actual_date: date | None = None
            if status == "Completed":
                actual_date = planned_date + timedelta(days=max(0, delay_by_dsp[dsp_id]))
                actual_str = actual_date.isoformat()
            else:
                actual_str = ""
            planned_str = planned_date.isoformat()
            
            # Inject Defect 1 (mixed date formats)
            if random.random() <0.03:
                planned_str = planned_date.strftime("%d/%m/%Y")
                if actual_date is not None:
                    actual_str = actual_date.strftime("%d/%m/%Y")
            
            # Inject Defect 5 (word type quantities)
            if random.random() <0.03:
                qty_val = random.choice(list(QTY_WORDS.values()))
            else:
                qty_val = str(qty) 
            
            # Inject Defect 2A (missing required fields)
            if random.random() < 0.005:
                wh_id = ""
            elif status == "Completed" and random.random() < 0.005:
                actual_str = ""
            
            # Inject Defect 2B(invalid non-positive quantity)
            if status == "Completed" and random.random() < 0.005:
                qty_val = str(random.choice([0,-3]))
            
            rows.append({
                "dispatch_id":dsp_id,
                "line_id":line_id,
                "warehouse_id":wh_id,
                "product_id":prd_id,
                "quantity":qty_val,
                "planned_dispatch_date":planned_str,
                "actual_dispatch_date":actual_str,
                "dispatch_status":status,
                "recipient_name": fake.name(),
                "recipient_address": fake.address().replace("\n",", "),
                "employee_id": f"EMP-{random.randint(1000,1999)}",
            })
        
        # Inject Defect 4 (orphan IDs on the first three days)
        if day_idx < 3:
            rows[0]["warehouse_id"] = "WH-999"
            rows[1]["product_id"] = "PRD-999"
        
        df = pd.DataFrame(rows)
        
        # Inject Defect 3 (exact duplicate records)
        dups = df.sample(n = 20, random_state= SEED + day_idx)
        df = pd.concat([df,dups], ignore_index = True)
        
        csv_path = os.path.join(OUT_DIR, f"dispatches_{date_str}.csv")
        df.to_csv(csv_path, index = False)
        
        db_df = df.copy()
        db_df["business_date"] = date_str
        all_frames.append(db_df)
        total_rows += len(df)
        
    print(f"Wrote {NUMS_DAYS} daily CSVs ({total_rows:,} total rows incl. duplicates) -> {OUT_DIR}")
    return pd.concat(all_frames, ignore_index = True)

def seed_dispatch_db(warehouses_df:pd.DataFrame, dispatches_df:pd.DataFrame) -> None:
    conn = psycopg2.connect(
        host = os.getenv("DISPATCH_DB_HOST","localhost"),
        port = int(os.getenv("DISPATCH_DB_PORT", "5433")),
        dbname = os.getenv("DISPATCH_DB_NAME","dispatch_ops"),
        user = os.getenv("POSTGRES_USER","postgres"),
        password=os.getenv("DISPATCH_DB_PASSWORD",""),
    )
    wh_cols = ["warehouse_id","warehouse_name","city","region"]
    wh_rows = [tuple(r) for r in warehouses_df[wh_cols].itertuples(index = False, name = None)]
    
    dsp_cols = ["dispatch_id","line_id","warehouse_id","product_id","quantity",
                "planned_dispatch_date", "actual_dispatch_date","dispatch_status",
                "recipient_name","recipient_address","employee_id","business_date",]
    # Storing blank strings as SQL NULL in dispatch-db so missing-field defects behave like real NULLS
    dsp_rows = [
        tuple(None if val == "" else val for val in row) for row in dispatches_df[dsp_cols].itertuples(index = False, name = None)   
    ]
    
    with conn:
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE dispatches, warehouses;")
            execute_values(cur,f"INSERT INTO warehouses ({', '.join(wh_cols)}) VALUES %s",wh_rows)
            execute_values(cur, f"INSERT INTO dispatches ({', '.join(dsp_cols)}) VALUES %s",dsp_rows, page_size = 2000,)
            cur.execute("SELECT COUNT(*) FROM warehouses;")
            wh_row = cur.fetchone()
            wh_count = wh_row[0] if wh_row else 0
            cur.execute("SELECT COUNT(*) FROM dispatches;")
            dsp_row = cur.fetchone()
            dsp_count = dsp_row[0] if dsp_row else 0
    conn.close()
    print(f"Seeded dispatch-db: {wh_count} warehouses, {dsp_count:,} dispatch rows.")
    
if __name__ == "__main__":
    warehouses = generate_warehouses()
    dispatches = generate_daily_dispatches()
    seed_dispatch_db(warehouses, dispatches)