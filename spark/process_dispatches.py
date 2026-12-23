"""
Activity 2.3: PySpark Medallion Parquet pipeline (Scenario 5).
Reads untouched files from data/landing/ and writes:
    - data/bronze/ (raw string copies, partitioned by ingest_date)
    - data/silver/ (cleaned, typed, deduplicated, PII dropped; dispatches partitioned by dispatch_date)
    - data/gold/daily_warehouse_dispatch.parquet
    - data/gold/dispatch_on_time_kpi.parquet

Run inside the Spark container from repo root:
    docker compose --profile spark run --rm spark python /home/jovyan/work/spark/process_dispatches.py
"""
from pathlib import Path
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

REPO_ROOT = Path(__file__).resolve().parent.parent
LANDING_DIR = REPO_ROOT / "data" / "landing"
BRONZE_DIR = REPO_ROOT / "data" / "bronze"
SILVER_DIR = REPO_ROOT / "data" / "silver"
GOLD_DIR = REPO_ROOT / "data" / "gold"

PII_COLUMNS = {"recipient_name","recipient_address","employee_id"}

QTY_WORD_MAP = {
    "one":1, "two":2, "three":3, "four":4,"five":5,
    "six":6,"seven":7,"eight":8,"nine":9,"ten":10,
    "twelve":12, "fifteen":15,"twenty":20,
}

def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("Scenario5WarehouseDispatch")
        .master("local[*]")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.hadoop.fs.permissions.umask-mode", "000")
        .getOrCreate()
    )
    
def parse_quantity(col_name: str):
    cleaned = F.lower(F.trim(F.col(col_name)))
    expr = F.lit(None).cast("int")
    for word, val in QTY_WORD_MAP.items():
        expr = F.when(cleaned == word, F.lit(val)).otherwise(expr)
    return F.when(cleaned.rlike(r"^-?[0-9]+$"), cleaned.cast("int")).otherwise(expr)

def parse_mixed_date(col_name: str):
    cleaned = F.trim(F.col(col_name))
    return (
        F.when(cleaned.rlike(r"^\d{4}-\d{2}-\d{2}$"), F.to_date(cleaned, "yyyy-MM-dd"))
        .when(cleaned.rlike(r"^\d{2}/\d{2}/\d{4}$"), F.to_date(cleaned, "dd/MM/yyyy"))
        .otherwise(F.lit(None).cast("date"))
    )

def null_if_blank(col):
    trimmed = F.trim(col)
    return F.when(trimmed == "", F.lit(None)).otherwise(trimmed)

def assert_no_pii(df, layer_name: str) -> None:
    if leaked:= PII_COLUMNS.intersection(set(df.columns)):
        raise ValueError(f"PII columns leaked into {layer_name}: {sorted(leaked)}")

def main() -> None:  # sourcery skip: extract-method
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    
    try:
        # Bronze layer: Read untouched landing files & save as Parquet
        bronze_warehouse = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "false")
            .csv(str(LANDING_DIR / "source=warehouses"))
            .withColumn("ingest_date", F.col("ingest_date").cast("string"))
            .withColumn("_source_file", F.col("_metadata.file_path"))
        )
        bronze_warehouse.write.mode("overwrite").partitionBy("ingest_date").parquet(
            str(BRONZE_DIR / "warehouses")
        )
        bronze_products = (
            spark.read
            .option("multiLine","true")
            .json(str(LANDING_DIR / "source=products"))
            .select(
                F.explode("products").alias("p"),
                F.col("ingest_date").cast("string").alias("ingest_date"),
                F.col("_metadata.file_path").alias("_source_file"),
            )
            .select(
                F.col("p.product_id").cast("string").alias("product_id"),
                F.col("p.product_name").cast("string").alias("product_name"),
                F.col("p.category").cast("string").alias("category"),
                F.col("p.unit_weight_kg").cast("string").alias("unit_weight_kg"),
                "ingest_date", "_source_file",
            )
        )
        bronze_products.write.mode("overwrite").partitionBy("ingest_date").parquet(
            str(BRONZE_DIR / "products")
        )
        
        bronze_dispatches = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "false")
            .csv(str(LANDING_DIR / "source=dispatches"))
            .withColumn("ingest_date", F.col("ingest_date").cast("string"))
            .withColumn("_source_file", F.col("_metadata.file_path"))
        )
        bronze_dispatches.write.mode("overwrite").partitionBy("ingest_date").parquet(
            str(BRONZE_DIR / "dispatches")
        )
        # Read back from Bronze for reproducible layered lineage
        
        wh_raw = spark.read.parquet(str(BRONZE_DIR / "warehouses"))
        prd_raw = spark.read.parquet(str(BRONZE_DIR / "products"))
        dsp_raw = spark.read.parquet(str(BRONZE_DIR / "dispatches"))
        
        print(
            f"[BRONZE] warehouses ={wh_raw.count():,} "
            f"products={prd_raw.count():,} dispatches={dsp_raw.count():,}"
        )
        # Silver layer: Clean, type, deduplicate, and strip PII
        wh_win = Window.partitionBy(F.upper(F.trim(F.col("warehouse_id")))).orderBy(
            F.col("ingest_date").desc()
        )
        silver_warehouse = (
            wh_raw.filter(null_if_blank(F.col("warehouse_id")).isNotNull())
            .withColumn("_rn", F.row_number().over(wh_win))
            .filter(F.col("_rn") == 1)
            .select(
                F.upper(F.trim(F.col("warehouse_id"))).alias("warehouse_id"),
                F.trim(F.col("warehouse_name")).alias("warehouse_name"),
                F.initcap(F.trim(F.col("city"))).alias("city"),
                F.initcap(F.trim(F.col("region"))).alias("region"),
                F.col("ingest_date").cast("date").alias("_business_date"),
                "_source_file",
            )
        )
        silver_warehouse.write.mode("overwrite").parquet(str(SILVER_DIR / "warehouses"))
        prd_win = Window.partitionBy(F.upper(F.trim(F.col("product_id")))).orderBy(
            F.col("ingest_date").desc()
        )
        silver_products = (
            prd_raw
            .filter(null_if_blank(F.col("product_id")).isNotNull())
            .withColumn("_rn", F.row_number().over(prd_win))
            .filter(F.col("_rn") == 1)
            .select(
                F.upper(F.trim(F.col("product_id"))).alias("product_id"),
                F.trim(F.col("product_name")).alias("product_name"),
                F.trim(F.col("category")).alias("category"),
                F.when(
                    F.trim(F.col("unit_weight_kg")).rlike(r"^[0-9]+(\.[0-9]+)?$"),
                    F.trim(F.col("unit_weight_kg")).cast("decimal(10,2)"),
                ).otherwise(F.lit(None).cast("decimal(10,2)")).alias("unit_weight_kg"),
                F.col("ingest_date").cast("date").alias("_business_date"),
                "_source_file",
            )
        )
        silver_products.write.mode("overwrite").parquet(str(SILVER_DIR / "products"))
        dsp_win = Window.partitionBy(F.trim(F.col("line_id"))).orderBy(
            F.col("ingest_date").desc()
        )
        silver_dispatches = (
            dsp_raw.withColumn("_rn", F.row_number().over(dsp_win))
            .filter(F.col("_rn") == 1)
            .select(
                F.trim(F.col("dispatch_id")).alias("dispatch_id"),
                F.trim(F.col("line_id")).alias("line_id"),
                F.upper(null_if_blank(F.col("warehouse_id"))).alias("warehouse_id"),
                F.upper(null_if_blank(F.col("product_id"))).alias("product_id"),
                parse_quantity("quantity").alias("quantity"),
                parse_mixed_date("planned_dispatch_date").alias("planned_dispatch_date"),
                parse_mixed_date("actual_dispatch_date").alias("actual_dispatch_date"),
                F.initcap(F.trim(F.col("dispatch_status"))).alias("dispatch_status"),
                F.col("ingest_date").cast("date").alias("_business_date"),
                "_source_file",
            )
            .filter(
                F.col("warehouse_id").isNotNull() 
                & F.col("planned_dispatch_date").isNotNull()
                & ~(
                    (F.coalesce(F.col("dispatch_status"), F.lit("")) == "Completed")
                    & (
                        F.col("quantity").isNull() | (F.col("quantity") <= 0) | F.col("actual_dispatch_date").isNull()
                    )
                )
            )
            .withColumn("dispatch_date", F.col("planned_dispatch_date"))
        )
        valid_wh_ids = (
            spark.read.parquet(str(SILVER_DIR / "warehouses"))
            .select("warehouse_id").distinct()
        )
        valid_prd_ids = (
            spark.read.parquet(str(SILVER_DIR / "products"))
            .select("product_id").distinct()
        )
        silver_dispatches = (
            silver_dispatches
            .join(valid_wh_ids, on="warehouse_id", how="left_semi")
            .join(valid_prd_ids, on="product_id", how="left_semi")
        )
        assert_no_pii(silver_dispatches, "silver.dispatches")
        silver_dispatches.write.mode("overwrite").partitionBy("dispatch_date").parquet(
            str(SILVER_DIR / "dispatches")
        )
        
        # Read back from Silver for Gold aggregations
        s_wh = spark.read.parquet(str(SILVER_DIR / "warehouses")).cache()
        s_prd = spark.read.parquet(str(SILVER_DIR / "products")).cache()
        s_dsp = spark.read.parquet(str(SILVER_DIR / "dispatches")).cache()
        
        print(
        f"[SILVER] warehouses={s_wh.count():,}, "
        f"products={s_prd.count():,}, dispatches={s_dsp.count():,}" 
        )
        # Gold layer: Business-ready aggregations mirroring PostgreSQL analytics
        gold_daily_dispatch = (
            s_dsp.filter(F.col("dispatch_status") == "Completed")
            .join(s_wh.select("warehouse_id", "warehouse_name", "region"), on = "warehouse_id", how = "inner")
            .join(s_prd.select("product_id","category","unit_weight_kg"), on = "product_id", how = "inner")
            .withColumnRenamed("category","product_category")
            .groupBy(
                "actual_dispatch_date","warehouse_id","warehouse_name",
                "region","product_category",
            )
            .agg(
                F.sum("quantity").cast("bigint").alias("total_units_dispatched"),
                F.round(
                    F.sum(F.col("quantity").cast("decimal(18,2)") * F.col("unit_weight_kg")),
                    2,
                ).cast("decimal(18,2)").alias("total_weight_kg"),
                F.countDistinct("dispatch_id").cast("bigint").alias("distinct_dispatch_count"),
            ) .orderBy("actual_dispatch_date","warehouse_id", "product_category")
        )
        assert_no_pii(gold_daily_dispatch, "gold.daily_warehouse_dispatch")
        gold_daily_dispatch.coalesce(1).write.mode("overwrite").parquet(
            str(GOLD_DIR / "daily_warehouse_dispatch.parquet")
        )
        
        shipment_level = (
            s_dsp.join(s_wh.select("warehouse_id","warehouse_name"), on = "warehouse_id", how = "inner")
            .groupBy("planned_dispatch_date", "warehouse_id", "warehouse_name","dispatch_id")
            .agg(
                F.max("dispatch_status").alias("dispatch_status"),
                F.max("actual_dispatch_date").alias("actual_dispatch_date"),
            )
        )
        gold_on_time_kpi = (
            shipment_level
            .groupBy("planned_dispatch_date","warehouse_id","warehouse_name")
            .agg(
                F.sum(F.when(F.col("dispatch_status") == "Completed", 1).otherwise(0))
                .cast("bigint").alias("total_completed_dispatches"),
                F.sum(
                    F.when(
                        (F.col("dispatch_status") == "Completed") & (F.col("actual_dispatch_date") <= F.col("planned_dispatch_date")), 1,
                    ).otherwise(0)
                ).cast("bigint").alias("on_time_dispatches"),
                F.sum(
                    F.when(
                        (F.col("dispatch_status") == "Completed") & (F.col("actual_dispatch_date") > F.col("planned_dispatch_date")),1,
                    ).otherwise(0)
                ).cast("bigint").alias("late_dispatches"),
                F.sum(F.when(F.col("dispatch_status") == "Cancelled",1).otherwise(0))
                .cast("bigint").alias("cancelled_dispatches"),
                F.count("*").cast("bigint").alias("total_scheduled_dispatches"),
            )
            .select(
                "planned_dispatch_date","warehouse_id","warehouse_name","total_completed_dispatches",
                "on_time_dispatches","late_dispatches",
                F.when(
                    F.col("total_completed_dispatches") > 0,
                    F.round(
                        (F.lit(100).cast("decimal(18,6)") * F.col("on_time_dispatches"))
                        / F.col("total_completed_dispatches").cast("decimal(18,0)"),2,
                    ).cast("decimal(10,2)"),
                ).alias("on_time_dispatch_pct"), "cancelled_dispatches",
                F.when(
                    F.col("total_scheduled_dispatches") > 0,
                    F.round(
                        (F.lit(100).cast("decimal(18,6)") * F.col("cancelled_dispatches"))
                        / F.col("total_scheduled_dispatches").cast("decimal(18,0)"),2,
                    ).cast("decimal(10,2)"),
                ).alias("cancellation_rate_pct"), "total_scheduled_dispatches",
            )
            .orderBy("planned_dispatch_date","warehouse_id")
        )
        assert_no_pii(gold_on_time_kpi,"gold.dispatch_on_time_kpi")
        gold_on_time_kpi.coalesce(1).write.mode("overwrite").parquet(
            str(GOLD_DIR / "dispatch_on_time_kpi.parquet")
        )
        print(
            f"[GOLD] daily_warehouse_dispatch={gold_daily_dispatch.count():,} rows, "
            f"dispatch_on_time_kpi={gold_on_time_kpi.count():,} rows"
        )
        print("\n--- Gold Category Totals (comparison with PostgreSQL Q1/Q2/Q4) ---")
        (
            gold_daily_dispatch.groupBy("product_category").agg(
                F.sum("total_units_dispatched").alias("total_units"),
                F.sum("total_weight_kg").alias("total_kg"),
            )
            .orderBy(F.col("total_units").desc())
            .show(truncate=False)
        )
        print("--- Gold Warehouse KPIs (comparison with PostgreSQL Q3/Q5) ---")
        (
            gold_on_time_kpi.groupBy("warehouse_id","warehouse_name").agg(
                F.sum("total_completed_dispatches").alias("completed"),
                F.round(
                    (F.lit(100).cast("decimal(18,6)") * F.sum("on_time_dispatches"))
                    / F.sum("total_completed_dispatches").cast("decimal(18,0)"),2,
                ).alias("overall_on_time_pct"),
                F.round(
                    (F.lit(100).cast("decimal(18,6)") * F.sum("cancelled_dispatches"))
                    / F.sum("total_scheduled_dispatches").cast("decimal(18,0)"),2,
                ).alias("overall_cancel_pct"),
            )
            .orderBy("warehouse_id")
            .show(truncate = False)
        )
        print("Silver dispatch partitions found:", sorted(p.name for p in (SILVER_DIR / "dispatches").glob("dispatch_date=*"))[:5],"...")
        print("OK PySpark Bronze -> Silver -> Gold pipeline completed")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
