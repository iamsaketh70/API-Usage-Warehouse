-- ============================================================
-- Daily Platform Health Dashboard
-- Key KPIs: DAU, throughput, error rate, revenue
-- ============================================================

SELECT
    kpi_date,
    daily_active_users,
    total_requests,
    total_tokens_processed,
    total_revenue_usd,
    avg_latency_ms,
    error_rate_pct,
    models_used,
    -- 7-day moving averages
    ROUND(AVG(total_requests) OVER (
        ORDER BY kpi_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ), 0)                                       AS requests_7d_avg,
    ROUND(AVG(total_revenue_usd) OVER (
        ORDER BY kpi_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ), 2)                                       AS revenue_7d_avg,
    ROUND(AVG(daily_active_users) OVER (
        ORDER BY kpi_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ), 0)                                       AS dau_7d_avg
FROM gold_platform_kpis
ORDER BY kpi_date;
