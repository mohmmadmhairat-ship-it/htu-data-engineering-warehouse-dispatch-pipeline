SELECT line_id, dispatch_id, dispatch_status, quantity, actual_dispatch_date
FROM {{ ref('stg_dispatches') }}
WHERE dispatch_status = 'Completed'
AND (
    quantity IS NULL
    OR quantity <= 0
    OR actual_dispatch_date IS NULL
)