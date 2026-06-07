
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select request_date
from "warehouse"."main_silver"."silver_request_events"
where request_date is null



  
  
      
    ) dbt_internal_test