{#
  dbt model: gold_monthly_invoice
  Monthly billing statement per user.
  Includes overage calculation vs subscription tier limit.
  Tags: gold, billing, invoice
#}

{{
  config(
    materialized = 'table',
    tags         = ['gold', 'billing', 'invoice'],
    description  = 'Monthly invoice with overage vs tier limit'
  )
}}

WITH monthly_usage AS (
    SELECT
        STRFTIME(request_date, '%Y-%m')    AS invoice_month,
        user_id,
        COUNT(*)                            AS total_requests,
        SUM(total_tokens)                   AS total_tokens,
        ROUND(SUM(total_cost_usd), 4)      AS total_cost_usd
    FROM {{ ref('silver_request_events') }}
    GROUP BY STRFTIME(request_date, '%Y-%m'), user_id
),

tier_limits (tier, monthly_limit_usd) AS (
    VALUES
        ('free',       0.00),
        ('developer',  25.00),
        ('team',       250.00),
        ('enterprise', 5000.00)
)

SELECT
    m.invoice_month,
    m.user_id,
    u.email,
    u.company_name,
    s.subscription_tier,
    m.total_requests,
    m.total_tokens,
    m.total_cost_usd,
    COALESCE(tl.monthly_limit_usd, 0)      AS monthly_limit_usd,
    ROUND(
        GREATEST(m.total_cost_usd - COALESCE(tl.monthly_limit_usd, 0), 0.0),
    4)                                      AS overage_usd

FROM monthly_usage m
JOIN {{ source('bronze', 'bronze_users') }} u USING (user_id)
LEFT JOIN (
    SELECT user_id, subscription_tier
    FROM {{ ref('silver_user_subscription_scd2') }}
    WHERE is_current = TRUE
) s USING (user_id)
LEFT JOIN tier_limits tl ON s.subscription_tier = tl.tier
