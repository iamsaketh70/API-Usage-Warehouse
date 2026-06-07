-- ============================================================
-- Revenue Breakdown by Model (Monthly)
-- Shows which LLMs generate the most revenue
-- ============================================================

SELECT
    date_format(report_date, 'yyyy-MM')  AS report_month,
    model_name,
    provider,
    SUM(total_requests)                  AS total_requests,
    SUM(unique_users)                    AS total_unique_users,
    SUM(total_tokens)                    AS total_tokens,
    ROUND(SUM(total_revenue_usd), 2)    AS total_revenue_usd,
    ROUND(AVG(avg_latency_ms), 2)       AS avg_latency_ms,
    ROUND(AVG(error_rate) * 100, 2)     AS avg_error_rate_pct
FROM gold_model_usage_report
GROUP BY
    date_format(report_date, 'yyyy-MM'),
    model_name,
    provider
ORDER BY total_revenue_usd DESC;
