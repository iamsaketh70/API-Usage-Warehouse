-- ============================================================
-- Cost Anomaly Detection
-- Flags users whose daily spend deviates significantly
-- from their rolling average (potential abuse or billing issues)
-- ============================================================

WITH user_daily_cost AS (
    SELECT
        billing_date,
        user_id,
        subscription_tier,
        SUM(total_cost_usd)   AS daily_cost_usd,
        SUM(total_requests)   AS daily_requests
    FROM gold_daily_billing
    GROUP BY billing_date, user_id, subscription_tier
),
with_rolling AS (
    SELECT
        *,
        AVG(daily_cost_usd) OVER (
            PARTITION BY user_id
            ORDER BY billing_date
            ROWS BETWEEN 29 PRECEDING AND 1 PRECEDING
        ) AS rolling_30d_avg,
        STDDEV(daily_cost_usd) OVER (
            PARTITION BY user_id
            ORDER BY billing_date
            ROWS BETWEEN 29 PRECEDING AND 1 PRECEDING
        ) AS rolling_30d_stddev
    FROM user_daily_cost
)
SELECT
    billing_date,
    user_id,
    subscription_tier,
    daily_cost_usd,
    daily_requests,
    ROUND(rolling_30d_avg, 4)                  AS rolling_avg,
    ROUND(rolling_30d_stddev, 4)               AS rolling_stddev,
    ROUND(
        (daily_cost_usd - rolling_30d_avg)
        / NULLIF(rolling_30d_stddev, 0), 2
    )                                           AS z_score
FROM with_rolling
WHERE rolling_30d_stddev > 0
  AND ABS((daily_cost_usd - rolling_30d_avg) / rolling_30d_stddev) > 3
ORDER BY billing_date DESC, daily_cost_usd DESC;
