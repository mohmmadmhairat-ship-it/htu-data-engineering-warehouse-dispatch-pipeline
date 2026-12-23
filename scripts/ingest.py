"""
Activity 2.1: Idempotent multi-source ingestion pipeline (Scenario 5)
Extract from dispatch-db and product-api into the landing zone, then loads into dispatch-dw's 'raw' schema with lineage metadata and run-level audit logging in raw.ingestion_log.
Examples (run from repo root):
    py -3.11 scripts/ingest.py --date 2026-11-01
    py -3.11 scripts/ingest.py --start-date 2026-11-01 --end-date 2026-11-30
    py -3.11 scripts/ingest.py --date 2026-11-02 --fail-after 500 #Activity 2.4 test
"""
import argparse
import csv
import json
import os
import sys
import time
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, TypeVar
import psycopg2
import requests
from dotenv import load_dotenv
from psycopg2.extras import execute_values

load_dotenv()
T = TypeVar("T")

MAX_RETRIES = 3
RETRY_DELAY_SECONDS = 5
CHUNKSIZE = 250

def utc_now_naive() -> datetime:
    """Return current UTC timestamp without tzinfo for PostgreSQL TIMESTAMP columns."""
    return datetime.now(timezone.utc).replace(tzinfo=None)

def empty_to_none(value: str | None) -> str | None:
    return None if value is None or value =="" else value

def json_to_text(value: Any) -> str | None:
    """Convert JSON values to text while keeping null.empty values as sql null."""
    return None if value is None or value =="" else str(value)

def get_conn(prefix: str, default_port: str, default_db: str):
    return psycopg2.connect(
        host=os.getenv(f"{prefix}_HOST","localhost"),
        port = int(os.getenv(f"{prefix}_PORT", default_port)),
        dbname = os.getenv(f"{prefix}_NAME",default_db),
        user = os.getenv("POSTGRES_USER","postgres"),
        password = os.getenv(f"{prefix}_PASSWORD",""),
        connect_timeout = 5,
    )
def run_with_retry(fn: Callable[[],T], label: str) -> T:
    last_err: Exception | None = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            return fn()
        except Exception as exc:
            last_err = exc
            print(f"  [Attempt {attempt}/{MAX_RETRIES}] {label} failed: {exc}")
            if attempt < MAX_RETRIES:
                time.sleep(RETRY_DELAY_SECONDS)
    assert last_err is not None
    raise last_err

def log_ingestion(dw_conn, run_id : str, business_date : date,
source_name : str, rows_read : int, rows_loaded : int,
status : str, started_at : datetime, completed_at: datetime) -> None:
    with dw_conn:
        with dw_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO raw.ingestion_log(
                    run_id, business_date, source_name, rows_read,
                    rows_loaded, status, started_at, completed_at
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s);
                """,
                (run_id, business_date, source_name, rows_read,
                rows_loaded, status, started_at, completed_at),
            )
def ingest_warehouse(db_conn,dw_conn,landing_dir:Path,run_id:str, bdate:date) -> None:
    started_at = utc_now_naive()
    date_str = bdate.isoformat()
    landing_file = landing_dir / "source=warehouses" / f"ingest_date={date_str}" / "warehouses.csv"
    source_file_str = landing_file.as_posix()
    cols = ["warehouse_id", "warehouse_name", "city", "region"]
    rows_read = 0
    
    try:
        def extract() -> int:
            with db_conn:
                with db_conn.cursor() as cur:
                    cur.execute(f"SELECT {', '.join(cols)} FROM warehouses ORDER BY warehouse_id;")
                    extracted = cur.fetchall()
            landing_file.parent.mkdir(parents=True,exist_ok=True)
            with landing_file.open("w", newline="", encoding="utf-8") as fh:
                writer = csv.writer(fh)
                writer.writerow(cols)
                writer.writerows(extracted)
            return len(extracted)
        
        rows_read = run_with_retry(extract,f"extract warehouses ({date_str})")
        
        ingested_at = utc_now_naive()
        with landing_file.open("r",newline="",encoding="utf-8") as fh:
            reader = csv.DictReader(fh)
            load_rows = [
                (
                    empty_to_none(r["warehouse_id"]),
                    empty_to_none(r["warehouse_name"]),
                    empty_to_none(r["city"]),
                    empty_to_none(r["region"]),
                    run_id,
                    ingested_at,
                    source_file_str,
                    bdate,
                ) for r in reader
            ]
        
        if len(load_rows) != rows_read:
            raise ValueError(f"Landing row mismatch for warehouses: extracted={rows_read}, file={len(load_rows)}")
    
        with dw_conn:
            with dw_conn.cursor() as cur:
                cur.execute("DELETE FROM raw.warehouses;")
                execute_values(
                cur,
                """
                INSERT INTO raw.warehouses (warehouse_id, warehouse_name, city, region,
                _run_id, _ingested_at, _source_file, _business_date) VALUES %s;
                """, load_rows,)
                cur.execute("SELECT COUNT(*) FROM raw.warehouses;")
                row = cur.fetchone()
                rows_loaded = int(row[0]) if row else 0
                if rows_loaded != rows_read:
                    raise ValueError(f"Load Validation failed for warehouses: read={rows_read}, loaded={rows_loaded}")
        log_ingestion(dw_conn, run_id,bdate,"warehouses",rows_read,rows_loaded,"SUCCESS",started_at,utc_now_naive())
        print(f"OK  raw.warehouses [{date_str}] run={run_id[:8]} read={rows_read} loaded={rows_loaded} -> {source_file_str}")
    
    except Exception as exc:
        log_ingestion(dw_conn, run_id,bdate,"warehouses",rows_read,0,"FAILED",started_at,utc_now_naive())
        print(f"Fail raw.warehouses [{date_str}] run={run_id[:8]} error={exc}")
        raise

def ingest_products(api_url : str, dw_conn ,landing_dir: Path, run_id: str, bdate: date) -> None:
    started_at = utc_now_naive()
    date_str = bdate.isoformat()
    landing_file = landing_dir / "source=products" / f"ingest_date={date_str}" / "products.json"
    source_file_str = landing_file.as_posix()
    rows_read = 0
    
    try:
        def extract() -> int:
            resp = requests.get(api_url, timeout=10)
            resp.raise_for_status()
            payload: dict[str, Any] = resp.json()
            products = payload.get("products")
            if not isinstance(products, list):
                raise ValueError("Product API JSON missing 'products' list.")
            expected_count = payload.get("count",len(products))
            if expected_count != len(products):
                raise ValueError(f"API count mismatch: count={expected_count}, items={len(products)}")
            landing_file.parent.mkdir(parents=True,exist_ok = True)
            with landing_file.open("w",encoding="utf-8") as fh:
                json.dump(payload, fh, indent = 2)
            return len(products)
        
        rows_read = run_with_retry(extract, f"extract products ({date_str})")
        
        ingested_at = utc_now_naive()
        with landing_file.open("r", encoding = "utf-8") as fh:
            payload_from_disk: dict[str,Any] = json.load(fh)
        items = payload_from_disk["products"]
        
        load_rows = [
            (
                json_to_text(p.get("product_id","")),
                json_to_text(p.get("product_name","")),
                empty_to_none(p.get("category","")),
                json_to_text(p.get("unit_weight_kg","")),
                run_id,
                ingested_at,
                source_file_str,
                bdate
            ) for p in items
        ]
        if len(load_rows) != rows_read:
            raise ValueError(f"Landing row mismatch for products: extracted={rows_read}, file={len(load_rows)}")
        
        with dw_conn:
            with dw_conn.cursor() as cur:
                cur.execute("DELETE FROM raw.products;")
                execute_values(cur,
                    """
                    INSERT INTO raw.products(product_id, product_name,category,unit_weight_kg,
                    _run_id, _ingested_at, _source_file, _business_date
                    ) VALUES %s;
                    """, load_rows)
                cur.execute("SELECT COUNT(*) FROM raw.products;")
                row = cur.fetchone()
                rows_loaded = int(row[0]) if row else 0
                if rows_loaded != rows_read:
                    raise ValueError(f"Load validation failed for products: read={rows_read}, loaded={rows_loaded}")
        
        log_ingestion(dw_conn, run_id, bdate, "products",rows_read, rows_loaded, "SUCCESS", started_at, utc_now_naive())
        print(f"OK  raw.products  [{date_str}] run={run_id[:8]} read={rows_read} loaded={rows_loaded} -> {source_file_str}")
        
    except Exception as exc:
        log_ingestion(dw_conn, run_id, bdate, "products",rows_read, 0, "FAILED", started_at, utc_now_naive())
        print(f"Fail raw.products  [{date_str}] run={run_id[:8]} error={exc}")
        raise

def ingest_dispatches(db_conn,dw_conn,landing_dir:Path,run_id:str, bdate:date, fail_after:int|None=None) -> None:
    started_at = utc_now_naive()
    date_str = bdate.isoformat()
    landing_file = landing_dir / "source=dispatches" / f"ingest_date={date_str}" / f"dispatches_{date_str}.csv"
    source_file_str = landing_file.as_posix()
    cols = ["dispatch_id", "line_id", "warehouse_id", "product_id",
            "quantity","planned_dispatch_date","actual_dispatch_date",
            "dispatch_status","recipient_name","recipient_address","employee_id"]
    rows_read = 0
    
    try:
        def extract() -> int:
            with db_conn:
                with db_conn.cursor() as cur:
                    cur.execute(f"SELECT {', '.join(cols)} FROM dispatches WHERE business_date = %s;", (bdate,),)
                    extracted = cur.fetchall()
            landing_file.parent.mkdir(parents=True,exist_ok=True)
            with landing_file.open("w", newline="", encoding="utf-8") as fh:
                writer = csv.writer(fh)
                writer.writerow(cols)
                writer.writerows(extracted)
            return len(extracted)
        
        rows_read = run_with_retry(extract,f"extract dispatches ({date_str})")
        if rows_read == 0:
            raise ValueError(f"no dispatch rows found in dispatch-db for business date={date_str}.")
            
        ingested_at = utc_now_naive()
        with landing_file.open("r",newline="",encoding="utf-8") as fh:
            reader = csv.DictReader(fh)
            load_rows = [
                (
                    empty_to_none(r["dispatch_id"]),
                    empty_to_none(r["line_id"]),
                    empty_to_none(r["warehouse_id"]),
                    empty_to_none(r["product_id"]),
                    empty_to_none(r["quantity"]),
                    empty_to_none(r["planned_dispatch_date"]),
                    empty_to_none(r["actual_dispatch_date"]),
                    empty_to_none(r["dispatch_status"]),
                    empty_to_none(r["recipient_name"]),
                    empty_to_none(r["recipient_address"]),
                    empty_to_none(r["employee_id"]),
                    run_id,
                    ingested_at,
                    source_file_str,
                    bdate,
                ) for r in reader
            ]
        if len(load_rows) != rows_read:
            raise ValueError(f"Landing row mismatch for dispatches: extracted={rows_read}, file={len(load_rows)}")
        
        insert_sql = """
        INSERT INTO raw.dispatches(dispatch_id,line_id,warehouse_id,product_id,quantity,
        planned_dispatch_date,actual_dispatch_date,dispatch_status,recipient_name,recipient_address,employee_id,
        _run_id, _ingested_at, _source_file, _business_date) VALUES %s"""
        
        # Incremental delete-then-insert inside a single transaction
        with dw_conn:
            with dw_conn.cursor() as cur:
                cur.execute("DELETE FROM raw.dispatches WHERE _business_date = %s;", (bdate,))
                inserted = 0
                for start in range(0, len(load_rows), CHUNKSIZE):
                    chunk = load_rows[start : start + CHUNKSIZE]
                    execute_values(cur,insert_sql,chunk)
                    inserted += len(chunk)
                    if fail_after is not None and inserted >= fail_after:
                        raise RuntimeError(
                            f"Simulated mid-run failure after inserting {inserted} rows; rolling back."
                        )
                cur.execute("SELECT COUNT(*) FROM raw.dispatches WHERE _business_date = %s;", (bdate,),)
                row = cur.fetchone()
                rows_loaded = int(row[0]) if row else 0
    
                if rows_loaded != rows_read:
                    raise ValueError(f"Load Validation failed for dispatches: read={rows_read}, loaded={rows_loaded}")
        log_ingestion(dw_conn, run_id,bdate,"dispatches",rows_read,rows_loaded,"SUCCESS",started_at,utc_now_naive())
        print(f"OK  raw.dispatches [{date_str}] run={run_id[:8]} read={rows_read} loaded={rows_loaded} -> {source_file_str}")
    
    except Exception as exc:
        log_ingestion(dw_conn, run_id,bdate,"dispatches",rows_read,0,"FAILED",started_at,utc_now_naive())
        print(f"Fail raw.dispatches [{date_str}] run={run_id[:8]} error={exc}")
        raise
    
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Scenario 5 idempotent ingestion pipeline.")
    parser.add_argument("--date", type=str, help="Single business date (YYYY-MM-DD).")
    parser.add_argument("--start-date", type=str, help="Start date for range backfill (YYYY-MM-DD).")
    parser.add_argument("--end-date",type=str,help="End date for range backfill (YYYY-MM-DD).")
    parser.add_argument("--fail-after",type=int,default=None, help="Optional Activity 2.4 flag: abort dispatch load after N uncommitted rows to test rollback.",)
    return parser.parse_args()

def resolve_dates(args: argparse.Namespace) -> list[date]:
    if args.date:
        return [date.fromisoformat(args.date)]
    if args.start_date and args.end_date:
        start = date.fromisoformat(args.start_date)
        end = date.fromisoformat(args.end_date)
        if end < start:
            raise ValueError("--end-date must be on or after --start-date.")
        return [start + timedelta(days=i) for i in range((end-start).days + 1)]
    raise ValueError("Provide either --date YYYY-MM-DD or both --start-date and --end-date.")

def main() -> int:
    args = parse_args()
    dates = resolve_dates(args)
    landing_dir = Path(os.getenv("LANDING_DIR","./data/landing"))
    api_url = os.getenv("PRODUCT_API_URL","http://localhost:8000/api/products")
    
    db_conn = get_conn("DISPATCH_DB", "5433","dispatch_ops")
    dw_conn = get_conn("DISPATCH_DW", "5434", "dispatch_warehouse")
    try:
        for bdate in dates:
            run_id = str(uuid.uuid4())
            print(f"\n=== Ingestion run {run_id} for {bdate.isoformat()} ===")
            ingest_warehouse(db_conn, dw_conn, landing_dir, run_id, bdate)
            ingest_products(api_url, dw_conn, landing_dir, run_id, bdate)
            ingest_dispatches(db_conn,dw_conn,landing_dir,run_id,bdate,fail_after=args.fail_after)
    finally:
        db_conn.close()
        dw_conn.close()
    return 0

if __name__ == "__main__":
    sys.exit(main())


