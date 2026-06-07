
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select surrogate_key
from "warehouse"."main_silver"."silver_user_subscription_scd2"
where surrogate_key is null



  
  
      
    ) dbt_internal_test