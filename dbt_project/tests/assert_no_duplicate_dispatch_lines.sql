SELECT line_id, COUNT(*) AS row_count 
FROM {{ ref('stg_dispatches') }} 
GROUP BY line_id
HAVING COUNT(*) > 1