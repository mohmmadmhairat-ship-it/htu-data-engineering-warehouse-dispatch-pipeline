-- Grain: one row per (actual_dispatch_date, warehouse_id, product_category) for Completed dispatches

SELECT d.actual_dispatch_date, d.warehouse_id,
    w.warehouse_name,w.region, p.category AS product_category,
    SUM(d.quantity) AS total_units_dispatched,
    ROUND(SUM(d.quantity * p.unit_weight_kg)::NUMERIC, 2) AS total_weight_kg,
    COUNT(DISTINCT d.dispatch_id) AS distinct_dispatch_count
FROM {{ ref('stg_dispatches') }} d
INNER JOIN {{ ref('stg_warehouses') }} w
    ON d.warehouse_id = w.warehouse_id
INNER JOIN {{ ref('stg_products') }} p
    ON d.product_id = p.product_id
WHERE d.dispatch_status = 'Completed'
GROUP BY d.actual_dispatch_date, d.warehouse_id,
    w.warehouse_name, w.region, p.category
ORDER BY
    d.actual_dispatch_date,
    d.warehouse_id,
    p.category

