"""
Activity 3.1: Orchestrated end-to-end pipeline DAG for Scenario 5 (Warehouse Dispatch).
Task graph:
    check_sources >> ingest_raw >> [dbt_build, spark_medallion] >> validate_reconciliation

Note: Defaults `business_date` to 2026-11-30 because the synthetic dataset is bounded to
Nov 2026 (2026-11-01..2026-11-30). In a live daily feed, pass `{{ ds }}` instead.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.providers.standard.operators.bash import BashOperator

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
}

with DAG(
    dag_id="scenario5_warehouse_dispatch",
    description="End-to-end Warehouse Dispatch pipeline (ingest -> dbt + PySpark -> reconcile)",
    default_args=default_args,
    start_date=datetime(2026, 11, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    params={
        "business_date": Param(
            "2026-11-30",
            type="string",
            pattern=r"^2026-11-(0[1-9]|[12][0-9]|30)$",
            description="Business date to ingest (YYYY-MM-DD within 2026-11-01..2026-11-30).",
        ),
    },
    tags=["scenario-5", "warehouse-dispatch", "data-engineering"],
) as dag:

    check_sources = BashOperator(
        task_id="check_sources",
        bash_command="""python - <<'EOF'
import os
import psycopg2
import requests

health_url = os.environ["PRODUCT_API_URL"].replace("/api/products", "/health")
resp = requests.get(health_url, timeout=10)
resp.raise_for_status()
print(f"OK product-api health: {resp.json()}")

for prefix, label in [("DISPATCH_DB", "dispatch-db"), ("DISPATCH_DW", "dispatch-dw")]:
    conn = psycopg2.connect(
        host=os.environ[f"{prefix}_HOST"],
        port=int(os.environ[f"{prefix}_PORT"]),
        dbname=os.environ[f"{prefix}_NAME"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ[f"{prefix}_PASSWORD"],
        connect_timeout=5,
    )
    with conn.cursor() as cur:
        cur.execute("SELECT 1;")
        cur.fetchone()
    conn.close()
    print(f"OK {label} connection")
EOF""",
    )

    ingest_raw = BashOperator(
        task_id="ingest_raw",
        bash_command='cd /opt/airflow/dispatch && python scripts/ingest.py --date "{{ params.business_date }}"',
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            "dbt build "
            "--project-dir /opt/airflow/dispatch/dbt_project "
            "--profiles-dir /opt/airflow/dispatch/dbt_project"
        ),
    )

    spark_medallion = BashOperator(
        task_id="spark_medallion",
        bash_command="python /opt/airflow/dispatch/spark/process_dispatches.py",
    )

    validate_reconciliation = BashOperator(
        task_id="validate_reconciliation",
        bash_command="""python - <<'EOF'
import os
import subprocess
from pathlib import Path
import psycopg2

business_date = "{{ params.business_date }}"
repo_root = Path("/opt/airflow/dispatch")
recon_dir = repo_root / "data" / "recon_pg"
recon_dir.mkdir(parents=True, exist_ok=True)

exports = [
    ("pg_daily_warehouse_dispatch.csv", "analytics.mart_daily_warehouse_dispatch"),
    ("pg_dispatch_on_time_kpi.csv", "analytics.mart_dispatch_on_time_kpi"),
]

conn = psycopg2.connect(
    host=os.environ["DISPATCH_DW_HOST"],
    port=int(os.environ["DISPATCH_DW_PORT"]),
    dbname=os.environ["DISPATCH_DW_NAME"],
    user=os.environ["POSTGRES_USER"],
    password=os.environ["DISPATCH_DW_PASSWORD"],
    connect_timeout=5,
)
try:
    conn.set_client_encoding("UTF8")
    with conn.cursor() as cur:
        # 1. Confirm latest audit row for each source on business_date succeeded
        cur.execute(
            '''
            SELECT source_name, status, rows_loaded
            FROM (
                SELECT source_name, status, rows_loaded,
                    ROW_NUMBER() OVER (PARTITION BY source_name ORDER BY log_id DESC) AS rn
                FROM raw.ingestion_log
                WHERE business_date = %s
            ) t
            WHERE rn = 1
            ORDER BY source_name;
            ''',
            (business_date,),
        )
        statuses = {row[0]: (row[1], row[2]) for row in cur.fetchall()}
        expected = {"warehouses", "products", "dispatches"}
        if set(statuses.keys()) != expected or any(v[0] != "SUCCESS" for v in statuses.values()):
            raise RuntimeError(f"Audit check failed for {business_date}: {statuses}")
        print(f"OK raw.ingestion_log check for {business_date}: {statuses}")

        # 2. Export analytics tables as UTF-8 CSVs for Spark reconciliation
        for filename, table_name in exports:
            out_path = recon_dir / filename
            with out_path.open("wb") as fh:
                cur.copy_expert(
                    f"COPY (SELECT * FROM {table_name}) TO STDOUT WITH CSV HEADER",
                    fh,
                )
            print(f"Exported {table_name} -> {out_path}")
finally:
    conn.close()

# 3. Compare PostgreSQL analytics vs. PySpark Gold Parquet row-by-row
subprocess.run(
    ["python", str(repo_root / "spark" / "reconcile_gold.py")],
    check=True,
)
print("OK cross-engine reconciliation passed with zero mismatches.")
EOF""",
    )

    check_sources >> ingest_raw >> [dbt_build, spark_medallion] >> validate_reconciliation