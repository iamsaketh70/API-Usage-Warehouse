
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select change_id
from "warehouse"."main"."bronze_subscription_changes"
where change_id is null



  
  
      
    ) dbt_internal_test