# Warehouse Dispatch Analytics Pipeline (Data Engineering AB — Scenario 5)

**Author:** Mohammad Maher AL-Mhairat  
**Course:** 00002044 — Data Engineering (Al Hussein Technical University, 2026–2027)  
**Scenario:** Scenario 5 — Warehouse Dispatch Analytics  

---

## 1. Project Overview

This repository contains an end-to-end, reproducible batch data pipeline built to support daily warehouse dispatch reporting and operational auditing. The pipeline ingests multi-source dispatch, warehouse, and product data into an immutable landing zone, loads and cleans records across a three-schema PostgreSQL warehouse (`raw`, `staging`, `analytics`) using **Python** and **dbt**, generates partitioned **Silver** and **Gold Parquet** outputs using **PySpark**, and orchestrates execution and data quality testing via **Apache Airflow** in **Docker**.

### Business Questions Answered
The analytical layer is structured to answer five operational business questions:
1. **Q1 (Daily Dispatch Volume):** How many units are dispatched daily from each warehouse?
2. **Q2 (Category Demand):** Which product categories account for the greatest dispatch volume?
3. **Q3 (On-Time Performance):** What percentage of completed dispatches leave on or before their planned dispatch date?
4. **Q4 (Outbound Weight & Freight Planning):** How does total daily outbound weight (in kg) break down across warehouses and product categories?
5. **Q5 (Cancellation Tracking):** What is the daily dispatch cancellation rate by warehouse?

---

## 2. Architecture & Key Design Decisions

### Pipeline Flow
1. **Data Sources:**
   - **Daily Dispatch CSV (`dispatches_YYYY-MM-DD.csv`):** Transactional dispatch line items, quantities, planned/actual dates, statuses, and sensitive fields (`recipient_name`, `recipient_address`, `employee_id`), ingested **incrementally by business date**.
   - **Warehouse Reference CSV (`warehouses.csv`):** Warehouse metadata (`warehouse_id`, `warehouse_name`, `city`, `region`), ingested as a **daily full snapshot**.
   - **Product Catalogue REST API (`GET /api/products`):** Local HTTP JSON endpoint returning `product_id`, `product_name`, `category`, and `unit_weight_kg`, ingested as a **daily full snapshot**.
2. **Immutable Landing Storage:**
   - `ingest.py` extracts incoming files and API payloads and saves unmodified copies into a date-partitioned landing directory (`landing/source=<entity>/ingest_date=YYYY-MM-DD/`). Preserving original files ensures full auditability and enables deterministic reprocessing without re-querying source systems.
3. **PostgreSQL Three-Schema Warehouse:**
   - **`raw` Schema:** Holds exact ingested records (`raw.dispatches`, `raw.warehouses`, `raw.products`) stored with flexible text types to prevent ingestion crashes, alongside `raw.ingestion_log` and four lineage metadata columns (`_run_id`, `_ingested_at`, `_source_file`, `_business_date`).
   - **`staging` Schema (dbt):** Cleans data types, converts text-typed numbers (e.g., `"seven"` $\rightarrow$ `7`), standardizes mixed date formats, deduplicates `line_id` records, filters invalid rows, and **drops sensitive fields** (`recipient_name`, `recipient_address`, `employee_id`).
   - **`analytics` Schema (dbt):** Builds business-ready summary tables (`analytics.mart_daily_warehouse_dispatch` at `(actual_dispatch_date, warehouse_id, product_category)` grain and `analytics.mart_dispatch_on_time_kpi` at `(planned_dispatch_date, warehouse_id)` grain across distinct `dispatch_id`s).
4. **PySpark Lakehouse Path:**
   - Reads raw files directly from the landing zone, applies matching cleaning and privacy rules to write date-partitioned **Silver Parquet** (`silver/dispatches/dispatch_date=YYYY-MM-DD/`), and aggregates **Gold Parquet** (`gold/daily_warehouse_dispatch.parquet`) to cross-check and reconcile totals against PostgreSQL `analytics`.

### Architectural Trade-Offs
- **Batch vs. Streaming:** Batch processing was selected over streaming because source dispatch files are exported daily and managers require dependable daily summaries rather than second-by-second telemetry. Batch processing keeps orchestration, testing, and Docker resource usage low.
- **Incremental vs. Full Loading:** Transactional dispatch files are loaded incrementally per business date using an idempotent delete-before-insert pattern on `_business_date`, ensuring fast runtimes and safe recovery without duplicates if a run fails partway through. Small reference lookups (`warehouses.csv` and `/api/products`) are loaded as full snapshots to capture updates cleanly.

---

## 3. Repository Structure

```text
├── airflow/
│   └── dags/                  # Airflow DAGs orchestrating ingestion, dbt, and PySpark
├── api/                       # Local mock HTTP REST API serving /api/products
├── dbt_project/
│   ├── models/
│   │   ├── staging/           # stg_dispatches, stg_warehouses, stg_products
│   │   └── analytics/         # mart_daily_warehouse_dispatch, mart_dispatch_on_time_kpi
│   └── tests/                 # Schema tests (uniqueness, not-null, relationships) & custom business rules
├── scripts/
│   ├── generate_data.py       # Deterministic synthetic data generator (fixed random seed)
│   └── ingest.py              # Idempotent ingestion to landing zone & PostgreSQL raw schema
├── spark/
│   └── process_parquet.py     # PySpark job producing Silver & Gold Parquet outputs
├── sql/
│   └── init_schemas.sql       # DDL initializing raw, staging, analytics schemas & raw.ingestion_log
├── .env.example               # Template for environment variables and database credentials
├── .gitignore                 # Excludes .env, local data volumes (landing/silver/gold), and logs
├── docker-compose.yml         # Multi-container setup (PostgreSQL, Airflow, Spark, Mock API)
├── requirements.txt           # Python dependencies
└── README.md
