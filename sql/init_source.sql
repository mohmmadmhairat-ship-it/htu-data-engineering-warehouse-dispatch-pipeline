-- Operational source database schema for dispatch-db (dispatch_ops)
-- Product catalogue records are served separately by the product-api (GET /api/products)

-- Reference table: clean warehouse master records
CREATE TABLE IF NOT EXISTS warehouses (
    warehouse_id TEXT PRIMARY KEY,
    warehouse_name TEXT NOT NULL,
    city TEXT,
    region TEXT
);

-- Transactional source table: intentionally uses TEXT columns and omits
-- PK/FK constraints so synthetic data quality defects can be seeded.
CREATE TABLE IF NOT EXISTS dispatches (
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
    business_date DATE NOT NULL
);
-- Speeds up daily incremental extraction (where business_date =%s)
CREATE INDEX IF NOT EXISTS idx_dispatches_business_date ON dispatches (business_date);