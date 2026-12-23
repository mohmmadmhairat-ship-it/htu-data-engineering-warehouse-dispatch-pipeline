-- Creating the three logical schema namespaces
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS analytics;

-- Raw dispatch transactions (from dispatches_YYYY-MM-DD.csv)
CREATE TABLE IF NOT EXISTS raw.dispatches (
    dispatch_id TEXT,
    line_id TEXT,
    warehouse_id TEXT,
    product_id TEXT,
    quantity TEXT,
    planned_dispatch_date TEXT,
    actual_dispatch_date TEXT,
    dispatch_status TEXT,
    recipient_name TEXT,
    recipient_address TEXT,
    employee_id TEXT,
    _run_id TEXT NOT NULL,
    _ingested_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    _source_file TEXT NOT NULL,
    _business_date DATE NOT NULL
);
-- Raw warehouse reference data (from warehouses.csv)
CREATE TABLE IF NOT EXISTS raw.warehouses (
    warehouse_id TEXT,
    warehouse_name TEXT,
    city TEXT,
    region TEXT,
    _run_id TEXT NOT NULL,
    _ingested_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    _source_file TEXT NOT NULL,
    _business_date DATE NOT NULL
);

-- Raw product catalogue data (from GET /api/products JSON)
CREATE TABLE IF NOT EXISTS raw.products (
    product_id TEXT,
    product_name TEXT,
    category TEXT,
    unit_weight_kg TEXT,
    _run_id TEXT NOT NULL,
    _ingested_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    _source_file TEXT NOT NULL,
    _business_date DATE NOT NULL
);

-- Ingestion audit log (for idempotency and failure recovery tracking)
CREATE TABLE IF NOT EXISTS raw.ingestion_log (
    log_id SERIAL PRIMARY KEY,
    run_id TEXT NOT NULL,
    business_date DATE NOT NULL,
    source_name TEXT NOT NULL,
    rows_read INTEGER NOT NULL,
    rows_loaded INTEGER NOT NULL,
    status TEXT NOT NULL,
    started_at TIMESTAMP NOT NULL,
    completed_at TIMESTAMP
);
