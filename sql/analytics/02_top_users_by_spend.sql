-- ============================================================
-- Top 20 Users by Total Spend (with tier and overage info)
-- Useful for account management and upsell identification
-- ============================================================

SELECT
    i.user_id,
    i.email,
    i.company_name,
    i.subscription_tier,
    COUNT(DISTINCT i.invoice_month)         AS active_months,
    SUM(i.total_requests)                   AS lifetime_requests,
    SUM(i.total_tokens)                     AS lifetime_tokens,
    ROUND(SUM(i.total_cost_usd), 2)        AS lifetime_spend_usd,
    ROUND(AVG(i.total_cost_usd), 2)        AS avg_monthly_spend_usd,
    ROUND(SUM(i.overage_usd), 2)           AS total_overage_usd
FROM gold_monthly_invoice i
GROUP BY
    i.user_id,
    i.email,
    i.company_name,
    i.subscription_tier
ORDER BY lifetime_spend_usd DESC
LIMIT 20;
