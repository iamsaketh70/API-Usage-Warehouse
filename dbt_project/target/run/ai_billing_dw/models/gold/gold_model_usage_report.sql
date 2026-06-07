
  
    
    

    create  table
      "warehouse"."main_gold"."gold_model_usage_report__dbt_tmp"
  
    as (
      



SELECT
    e.request_date                              AS report_date,
    e.model_name,
    m.provider,
    COUNT(DISTINCT e.user_id)                   AS unique_users,
    COUNT(*)                                    AS total_requests,
    SUM(e.total_tokens)                         AS total_tokens,
    ROUND(SUM(e.total_cost_usd), 4)            AS total_revenue_usd,
    ROUND(AVG(e.latency_ms), 2)               AS avg_latency_ms,
    ROUND(
        SUM(CASE WHEN NOT e.is_successful THEN 1 ELSE 0 END)
        * 1.0 / COUNT(*),
    4)                                          AS error_rate

FROM "warehouse"."main_silver"."silver_request_events" e
LEFT JOIN "warehouse"."main"."bronze_models" m
    USING (model_name)

GROUP BY e.request_date, e.model_name, m.provider
    );
  
  