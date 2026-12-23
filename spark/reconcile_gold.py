"""
Cross-engine reconciliation: compares PostgreSQL analytics CSV exports
against PySpark Gold Parquet outputs row-by-row.
"""
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F 

REPO_ROOT = Path(__file__).resolve().parent.parent
GOLD_DIR = REPO_ROOT / "data" / "gold"
PG_DIR = REPO_ROOT / "data" / "recon_pg"

def compare_tables(spark: SparkSession, label: str, pg_csv: str, gold_parquet: str, casts: dict[str,str]) -> None:
    pg_df = spark.read.option("header","true").csv(str(PG_DIR / pg_csv))
    gold_df = spark.read.parquet(str(GOLD_DIR / gold_parquet))
    
    for col_name, dtype in casts.items():
        pg_df = pg_df.withColumn(col_name, F.col(col_name).cast(dtype))
        gold_df = gold_df.withColumn(col_name, F.col(col_name).cast(dtype))
    
    cols = list(casts.keys())
    pg_df = pg_df.select(*cols)
    gold_df = gold_df.select(*cols)
    
    pg_only = pg_df.exceptAll(gold_df).count()
    gold_only = gold_df.exceptAll(pg_df).count()
    
    print(
        f"[RECON] {label}: pg_rows={pg_df.count():,}, gold_rows={gold_df.count():,}, "
        f"pg_only={pg_only}, gold_only={gold_only}"
    )
    if pg_only != 0 or gold_only != 0:
        raise RuntimeError(
            f"Reconciliation mismatch for {label}: pg_only={pg_only}, gold_only={gold_only}"
        )

def main() -> None:
    spark = (
        SparkSession.builder
        .appName("ReconcileGoldVsPostgres")
        .master("local[*]")
        .config("spark.sql.ansi.enabled","false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    
    try:
        compare_tables(
            spark,"daily_warehouse_dispatch","pg_daily_warehouse_dispatch.csv",
            "daily_warehouse_dispatch.parquet",
            {
                "actual_dispatch_date":"date",
                "warehouse_id":"string",
                "warehouse_name":"string",
                "region":"string",
                "product_category":"string",
                "total_units_dispatched":"bigint",
                "total_weight_kg":"decimal(18,2)",
                "distinct_dispatch_count":"bigint"
            },
        )
        compare_tables(
            spark,
            "dispatch_on_time_kpi", "pg_dispatch_on_time_kpi.csv",
            "dispatch_on_time_kpi.parquet",
            {
                "planned_dispatch_date": "date",
                "warehouse_id":"string",
                "warehouse_name":"string",
                "total_completed_dispatches":"bigint",
                "on_time_dispatches":"bigint",
                "late_dispatches":"bigint",
                "on_time_dispatch_pct":"decimal(10,2)",
                "cancelled_dispatches":"bigint",
                "cancellation_rate_pct": "decimal(10,2)",
                "total_scheduled_dispatches":"bigint",
            },
        )
    finally:
        spark.stop()

if __name__ == "__main__":
    main()