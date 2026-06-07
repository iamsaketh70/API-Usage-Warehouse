{#
  dbt model: gold_daily_billing
  Per-user, per-model daily billing summary.
  Consumed by billing dashboards and finance reports.
  Tags: gold, billing, finance
#}

{{
  config(
    materialized = 'table',
    tags         = ['gold', 'billing'],
    description  = 'Daily cost breakdown per user per model'
  )
}}

SELECT
    e.request_date                              AS billing_date,
    e.user_id,
    COALESCE(s.subscription_tier, 'unknown')   AS subscription_tier,
    e.model_name,

    COUNT(*)                                   AS total_requests,
    SUM(CASE WHEN e.is_successful THEN 1 ELSE 0 END)     AS successful_requests,
    SUM(CASE WHEN NOT e.is_successful THEN 1 ELSE 0 END) AS failed_requests,

    SUM(e.input_tokens)                        AS total_input_tokens,
    SUM(e.output_tokens)                       AS total_output_tokens,
    SUM(e.total_tokens)                        AS total_tokens,

    ROUND(SUM(e.total_cost_usd), 4)           AS total_cost_usd,
    ROUND(AVG(e.latency_ms), 2)               AS avg_latency_ms,
    APPROX_QUANTILE(e.latency_ms, 0.99)       AS p99_latency_ms

FROM {{ ref('silver_request_events') }} e
LEFT JOIN (
    SELECT user_id, subscription_tier
    FROM {{ ref('silver_user_subscription_scd2') }}
    WHERE is_current = TRUE
) s USING (user_id)

GROUP BY
    e.request_date,
    e.user_id,
    COALESCE(s.subscription_tier, 'unknown'),
    e.model_name
