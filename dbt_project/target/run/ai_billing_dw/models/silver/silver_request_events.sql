
  
    
    

    create  table
      "warehouse"."main_silver"."silver_request_events__dbt_tmp"
  
    as (
      

WITH ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY request_id
            ORDER BY _ingested_at DESC
        ) AS _rn
    FROM "warehouse"."main"."bronze_request_logs"
),

deduped AS (
    SELECT * EXCLUDE (_rn)
    FROM ranked
    WHERE _rn = 1
),

enriched AS (
    SELECT
        d.request_id,
        d.api_key_id,
        d.user_id,
        d.model_name,
        d.request_timestamp,
        d.request_timestamp::DATE                        AS request_date,
        EXTRACT(hour FROM d.request_timestamp)::INTEGER  AS request_hour,
        d.input_tokens,
        d.output_tokens,
        d.total_tokens,
        d.latency_ms,
        d.status_code,
        (d.status_code = 200)                            AS is_successful,
        d.endpoint,
        d.error_message,

        -- Cost = tokens / 1000 × price_per_1k
        ROUND(d.input_tokens  / 1000.0 * COALESCE(m.input_cost_per_1k_tokens,  0), 6) AS input_cost_usd,
        ROUND(d.output_tokens / 1000.0 * COALESCE(m.output_cost_per_1k_tokens, 0), 6) AS output_cost_usd,
        ROUND(
            d.input_tokens  / 1000.0 * COALESCE(m.input_cost_per_1k_tokens,  0) +
            d.output_tokens / 1000.0 * COALESCE(m.output_cost_per_1k_tokens, 0),
        6)                                               AS total_cost_usd,

        NOW() AS _dbt_processed_at

    FROM deduped d
    LEFT JOIN "warehouse"."main"."bronze_models" m
        USING (model_name)
)

SELECT * FROM enriched
    );
  
  