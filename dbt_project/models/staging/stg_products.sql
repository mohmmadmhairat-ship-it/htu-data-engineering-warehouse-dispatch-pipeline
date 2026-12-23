-- Grain: one row per product (unique product_id)
WITH ranked AS (
    SELECT
        UPPER(TRIM(product_id)) AS product_id,
        TRIM(product_name) AS product_name,
        TRIM(category) AS category,
        CASE
            WHEN TRIM(unit_weight_kg) ~ '^[0-9]+(\.[0-9]+)?$'
                THEN TRIM(unit_weight_kg)::NUMERIC(10,2)
            ELSE NULL
        END AS unit_weight_kg,
        _run_id, _ingested_at, _source_file, _business_date,
        ROW_NUMBER() OVER (
            PARTITION BY UPPER(TRIM(product_id))
            ORDER BY _ingested_at DESC, _business_date DESC
        ) AS _rn
        FROM {{ source('raw','products')}}
        WHERE NULLIF(TRIM(product_id),'') IS NOT NULL
)

SELECT
    product_id, product_name, category, unit_weight_kg,
    _run_id, _ingested_at, _source_file, _business_date
    FROM ranked WHERE _rn = 1