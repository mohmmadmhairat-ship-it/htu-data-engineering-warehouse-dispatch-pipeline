"""
Single-command cross-engine reconciliation (PostgreSQL analytics vs. PySpark Gold).
Exports clean UTF-8 CSVs via psycopg2 COPY (bypassing PowerShell redirection and
container /tmp copies), then runs spark/reconcile_gold.py inside the Spark container.

Run from anywhere inside the repo:
    py -3.11 scripts/reconcile.py
"""
import os
import subprocess
import sys
from pathlib import Path

import psycopg2
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parent.parent
RECON_DIR = REPO_ROOT / "data" / "recon_pg"

load_dotenv(REPO_ROOT / ".env")

EXPORTS = [
    ("pg_daily_warehouse_dispatch.csv", "analytics.mart_daily_warehouse_dispatch"),
    ("pg_dispatch_on_time_kpi.csv", "analytics.mart_dispatch_on_time_kpi"),
]


def export_postgres_tables() -> None:
    RECON_DIR.mkdir(parents=True, exist_ok=True)
    conn = psycopg2.connect(
        host=os.getenv("DISPATCH_DW_HOST", "localhost"),
        port=int(os.getenv("DISPATCH_DW_PORT", "5434")),
        dbname=os.getenv("DISPATCH_DW_NAME", "dispatch_warehouse"),
        user=os.getenv("POSTGRES_USER", "postgres"),
        password=os.getenv("DISPATCH_DW_PASSWORD", ""),
        connect_timeout=5,
    )
    try:
        conn.set_client_encoding("UTF8")
        with conn:
            with conn.cursor() as cur:
                for filename, table_name in EXPORTS:
                    out_path = RECON_DIR / filename
                    sql = f"COPY (SELECT * FROM {table_name}) TO STDOUT WITH CSV HEADER"
                    # Binary mode writes raw UTF-8 bytes from Postgres without Windows encoding/newline translation
                    with out_path.open("wb") as fh:
                        cur.copy_expert(sql, fh)
                    print(f"Exported {table_name} -> {out_path.relative_to(REPO_ROOT)}")
    finally:
        conn.close()


def run_spark_reconciliation() -> int:
    cmd = [
        "docker", "compose", "--profile", "spark", "run", "--rm",
        "spark", "python", "/home/jovyan/work/spark/reconcile_gold.py",
    ]
    print(f"Running: {' '.join(cmd)}")
    result = subprocess.run(cmd, cwd=REPO_ROOT, check=False)
    return result.returncode


def main() -> int:
    export_postgres_tables()
    return run_spark_reconciliation()


if __name__ == "__main__":
    sys.exit(main())