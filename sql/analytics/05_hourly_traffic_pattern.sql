-- ============================================================
-- Hourly Traffic Pattern Analysis
-- Identifies peak usage hours for capacity planning
-- ============================================================

SELECT
    request_hour,
    COUNT(*)                                AS total_requests,
    COUNT(DISTINCT user_id)                 AS unique_users,
    SUM(total_tokens)                       AS total_tokens,
    ROUND(AVG(latency_ms), 2)              AS avg_latency_ms,
    ROUND(SUM(total_cost_usd), 2)          AS total_revenue_usd,
    ROUND(
        SUM(CASE WHEN is_successful = FALSE THEN 1 ELSE 0 END)
        * 100.0 / COUNT(*), 2
    )                                       AS error_rate_pct
FROM silver_request_events
GROUP BY request_hour
ORDER BY request_hour;
