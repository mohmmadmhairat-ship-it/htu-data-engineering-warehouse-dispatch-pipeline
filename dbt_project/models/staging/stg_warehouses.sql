-- Grain: one row per warehouse (unique warehouse_id)
WITH ranked AS (
    SELECT
        UPPER(TRIM(warehouse_id)) AS warehouse_id,
        TRIM(warehouse_name) AS warehouse_name,
        INITCAP(TRIM(city)) AS city,
        INITCAP(TRIM(region)) AS region,
        _run_id,_ingested_at,_source_file,_business_date,
        ROW_NUMBER() OVER (
            PARTITION BY UPPER(TRIM(warehouse_id))
            ORDER BY _ingested_at DESC, _business_date DESC
        ) as _rn
        FROM {{ source('raw', 'warehouses') }}
        WHERE NULLIF(TRIM(warehouse_id), '') IS NOT NULL
)

SELECT warehouse_id, warehouse_name, city, region,
    _run_id, _ingested_at, _source_file, _business_date
    FROM ranked WHERE _rn = 1