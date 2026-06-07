
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select api_key_id
from "warehouse"."main"."bronze_api_keys"
where api_key_id is null



  
  
      
    ) dbt_internal_test