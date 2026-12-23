--Grain: one row per unique dispatch line (line_id)
-- PII columns (recipient_name, recipient_address, employee_id) are intentionally excluded.

WITH deduplicated AS (
    SELECT
        TRIM(dispatch_id) AS dispatch_id,
        TRIM(line_id) AS line_id,
        NULLIF(UPPER(TRIM(warehouse_id)),'') AS warehouse_id,
        NULLIF(UPPER(TRIM(product_id)),'') AS product_id,
        LOWER(TRIM(quantity)) AS quantity_raw,
        TRIM(planned_dispatch_date) AS planned_date_raw,
        TRIM(actual_dispatch_date) AS actual_date_raw,
        INITCAP(TRIM(dispatch_status)) AS dispatch_status,
        _run_id, _ingested_at, _source_file, _business_date,
        ROW_NUMBER() OVER (
            PARTITION BY TRIM(line_id)
            ORDER BY _ingested_at DESC, _business_date DESC
        ) AS _rn
        FROM {{ source('raw','dispatches') }}
),

typed AS (
    SELECT
        dispatch_id,
        line_id,
        warehouse_id,
        product_id,
        CASE
            WHEN quantity_raw = 'one' THEN 1
            WHEN quantity_raw = 'two' THEN 2
            WHEN quantity_raw = 'three' THEN 3
            WHEN quantity_raw = 'four' THEN 4
            WHEN quantity_raw = 'five' THEN 5
            WHEN quantity_raw = 'six' THEN 6
            WHEN quantity_raw = 'seven' THEN 7
            WHEN quantity_raw = 'eight' THEN 8
            WHEN quantity_raw = 'nine' THEN 9
            WHEN quantity_raw = 'ten' THEN 10
            WHEN quantity_raw = 'twelve' THEN 12
            WHEN quantity_raw = 'fifteen' THEN 15
            WHEN quantity_raw = 'twenty' THEN 20
            WHEN quantity_raw ~ '^-?[0-9]+$' THEN quantity_raw::INTEGER
            ELSE NULL
        END AS quantity,
        CASE
            WHEN planned_date_raw ~ '^\d{4}-\d{2}-\d{2}$'
                THEN TO_DATE(planned_date_raw, 'YYYY-MM-DD')
            WHEN planned_date_raw ~ '^\d{2}/\d{2}/\d{4}$'
                THEN TO_DATE(planned_date_raw, 'DD/MM/YYYY')
            ELSE NULL
        END AS planned_dispatch_date,
        CASE
            WHEN actual_date_raw ~ '^\d{4}-\d{2}-\d{2}$'
                THEN TO_DATE(actual_date_raw, 'YYYY-MM-DD')
            WHEN actual_date_raw ~ '^\d{2}/\d{2}/\d{4}$'
                THEN TO_DATE(actual_date_raw, 'DD/MM/YYYY')
            ELSE NULL
        END AS actual_dispatch_date,
        dispatch_status,
        _run_id,
        _ingested_at,
        _source_file,
        _business_date
    FROM deduplicated WHERE _rn = 1
)

SELECT t.dispatch_id,t.line_id,t.warehouse_id,t.product_id,
    t.quantity,t.planned_dispatch_date,t.actual_dispatch_date,
    t.dispatch_status,t._run_id,t._ingested_at,t._source_file,
    t._business_date FROM typed t
WHERE t.warehouse_id IS NOT NULL
AND t.planned_dispatch_date IS NOT NULL
AND NOT (
    COALESCE(t.dispatch_status, '') = 'Completed'
    AND (
        t.quantity IS NULL
        OR t.quantity <= 0
        OR t.actual_dispatch_date IS NULL
    )
)
AND EXISTS (
    SELECT 1
    FROM {{ ref('stg_warehouses') }} w
    WHERE w.warehouse_id = t.warehouse_id
)
AND EXISTS (
    SELECT 1
    FROM {{ ref('stg_products') }} p
    WHERE p.product_id = t.product_id
)