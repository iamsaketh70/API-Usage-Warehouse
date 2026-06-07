
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select total_cost_usd
from "warehouse"."main_silver"."silver_request_events"
where total_cost_usd is null



  
  
      
    ) dbt_internal_test