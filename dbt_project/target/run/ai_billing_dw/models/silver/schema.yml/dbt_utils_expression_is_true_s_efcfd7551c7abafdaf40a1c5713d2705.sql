
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  



select
    1
from "warehouse"."main_silver"."silver_request_events"

where not(total_cost_usd >= 0)


  
  
      
    ) dbt_internal_test