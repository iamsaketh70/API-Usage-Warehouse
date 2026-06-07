
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select email
from "warehouse"."main"."bronze_users"
where email is null



  
  
      
    ) dbt_internal_test