-- Grain: one row per (planned_dispatch_date, warehouse_id) across distinct scheduled dispatch_ids
WITH shipment_level AS (
    SELECT d.planned_dispatch_date, d.warehouse_id, w.warehouse_name, d.dispatch_id,
        MAX(d.dispatch_status) AS dispatch_status,
        MAX(d.actual_dispatch_date) AS actual_dispatch_date
    FROM {{ ref('stg_dispatches') }} d
    INNER JOIN {{ ref('stg_warehouses') }} w
        ON d.warehouse_id = w.warehouse_id
    GROUP BY d.planned_dispatch_date, d.warehouse_id,
            w.warehouse_name, d.dispatch_id
)

SELECT planned_dispatch_date, warehouse_id, warehouse_name,
    COUNT(*) FILTER (WHERE dispatch_status = 'Completed') AS total_completed_dispatches,
    COUNT(*) FILTER (
        WHERE dispatch_status = 'Completed'
            AND actual_dispatch_date <= planned_dispatch_date
    ) AS on_time_dispatches,
    COUNT(*) FILTER (
        WHERE dispatch_status = 'Completed'
            AND actual_dispatch_date > planned_dispatch_date
    ) AS late_dispatches,
    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE dispatch_status = 'Completed'
                AND actual_dispatch_date <= planned_dispatch_date
        ) / NULLIF(COUNT(*) FILTER (WHERE dispatch_status = 'Completed'), 0),
        2
    ) AS on_time_dispatch_pct,
    COUNT(*) FILTER (WHERE dispatch_status = 'Cancelled') AS cancelled_dispatches,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE dispatch_status = 'Cancelled')
        / NULLIF(COUNT(*),0),
        2
    ) AS cancellation_rate_pct,
    COUNT(*) AS total_scheduled_dispatches FROM shipment_level
    GROUP BY planned_dispatch_date, warehouse_id, warehouse_name
    ORDER BY planned_dispatch_date, warehouse_id