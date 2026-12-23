SELECT *
FROM {{ ref('mart_dispatch_on_time_kpi') }}
WHERE (on_time_dispatch_pct IS NOT NULL AND (on_time_dispatch_pct < 0 OR on_time_dispatch_pct > 100))
    OR (cancellation_rate_pct IS NOT NULL AND (cancellation_rate_pct < 0 OR cancellation_rate_pct > 100))
    OR (on_time_dispatches + late_dispatches != total_completed_dispatches)
    OR (total_completed_dispatches + cancelled_dispatches > total_scheduled_dispatches)