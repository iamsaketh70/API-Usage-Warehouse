
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select is_successful
from "warehouse"."main_silver"."silver_request_events"
where is_successful is null



  
  
      
    ) dbt_internal_test