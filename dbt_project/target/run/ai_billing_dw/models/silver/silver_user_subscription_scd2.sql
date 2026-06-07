
  
    
    

    create  table
      "warehouse"."main_silver"."silver_user_subscription_scd2__dbt_tmp"
  
    as (
      

WITH initial_records AS (
    -- Every user starts on the tier they signed up with
    SELECT
        user_id,
        email,
        company_name,
        country,
        subscription_tier,
        is_active,
        signup_date AS effective_from
    FROM "warehouse"."main"."bronze_users"
),

change_records AS (
    -- Every upgrade/downgrade becomes a new tier record
    SELECT
        sc.user_id,
        u.email,
        u.company_name,
        u.country,
        sc.new_tier      AS subscription_tier,
        u.is_active,
        sc.change_date   AS effective_from
    FROM "warehouse"."main"."bronze_subscription_changes" sc
    JOIN "warehouse"."main"."bronze_users" u
        USING (user_id)
),

all_records AS (
    SELECT * FROM initial_records
    UNION ALL
    SELECT * FROM change_records
),

with_end_date AS (
    SELECT
        ROW_NUMBER() OVER ()   AS surrogate_key,
        user_id,
        email,
        company_name,
        country,
        subscription_tier,
        is_active,
        effective_from,
        -- LEAD gives us the start of the NEXT record = end of this one
        LEAD(effective_from) OVER (
            PARTITION BY user_id
            ORDER BY effective_from
        ) AS effective_to
    FROM all_records
)

SELECT
    surrogate_key,
    user_id,
    email,
    company_name,
    country,
    subscription_tier,
    is_active,
    effective_from,
    effective_to,
    (effective_to IS NULL) AS is_current   -- NULL end date means it's the current tier
FROM with_end_date
ORDER BY user_id, effective_from
    );
  
  