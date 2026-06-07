
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    

with all_values as (

    select
        subscription_tier as value_field,
        count(*) as n_records

    from "warehouse"."main_silver"."silver_user_subscription_scd2"
    group by subscription_tier

)

select *
from all_values
where value_field not in (
    'free','developer','team','enterprise'
)



  
  
      
    ) dbt_internal_test