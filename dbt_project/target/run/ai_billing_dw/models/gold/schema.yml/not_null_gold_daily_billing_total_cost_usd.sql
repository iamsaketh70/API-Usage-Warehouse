
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select total_cost_usd
from "warehouse"."main_gold"."gold_daily_billing"
where total_cost_usd is null



  
  
      
    ) dbt_internal_test