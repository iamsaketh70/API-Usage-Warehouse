{#
  dbt model: gold_platform_kpis
  Daily platform-wide health metrics (KPI dashboard).
  Includes 7-day rolling averages for trend visibility.
#}

{{
  config(
    materialized = 'table',
    tags         = ['gold', 'kpis', 'executive'],
    description  = 'Daily platform KPIs with 7-day rolling averages'
  )
}}

SELECT
    request_date                               AS kpi_date,
    COUNT(DISTINCT user_id)                    AS daily_active_users,
    COUNT(*)                                   AS total_requests,
    SUM(total_tokens)                          AS total_tokens_processed,
    ROUND(SUM(total_cost_usd), 2)             AS total_revenue_usd,
    ROUND(AVG(latency_ms), 2)                 AS avg_latency_ms,
    ROUND(
        SUM(CASE WHEN NOT is_successful THEN 1 ELSE 0 END)
        * 100.0 / COUNT(*),
    2)                                         AS error_rate_pct,
    COUNT(DISTINCT model_name)                 AS models_used,

    -- 7-day rolling average revenue
    ROUND(AVG(SUM(total_cost_usd)) OVER (
        ORDER BY request_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ), 2)                                      AS revenue_7d_avg,

    -- 7-day rolling average daily active users
    ROUND(AVG(COUNT(DISTINCT user_id)) OVER (
        ORDER BY request_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ), 0)                                      AS dau_7d_avg

FROM {{ ref('silver_request_events') }}
GROUP BY request_date
ORDER BY kpi_date
