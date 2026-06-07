
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select user_id
from "warehouse"."main_silver"."silver_user_subscription_scd2"
where user_id is null



  
  
      
    ) dbt_internal_test