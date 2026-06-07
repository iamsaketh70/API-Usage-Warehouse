-- ============================================================
-- Subscription Tier Migration Analysis (SCD Type 2)
-- Tracks how users move between tiers over time
-- ============================================================

-- Current distribution
SELECT
    subscription_tier,
    COUNT(*)                       AS user_count,
    ROUND(COUNT(*) * 100.0 /
        SUM(COUNT(*)) OVER (), 2) AS pct_of_total
FROM silver_user_subscription_scd2
WHERE is_current = TRUE
GROUP BY subscription_tier
ORDER BY user_count DESC;

-- Tier migration patterns
SELECT
    prev.subscription_tier   AS from_tier,
    curr.subscription_tier   AS to_tier,
    COUNT(*)                 AS migration_count
FROM silver_user_subscription_scd2 curr
JOIN silver_user_subscription_scd2 prev
    ON curr.user_id = prev.user_id
    AND prev.effective_to = curr.effective_from
GROUP BY prev.subscription_tier, curr.subscription_tier
ORDER BY migration_count DESC;
