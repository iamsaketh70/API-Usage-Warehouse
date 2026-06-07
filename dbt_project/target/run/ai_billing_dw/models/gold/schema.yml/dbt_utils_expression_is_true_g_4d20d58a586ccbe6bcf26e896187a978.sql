
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  



select
    1
from "warehouse"."main_gold"."gold_model_usage_report"

where not(error_rate BETWEEN 0 AND 1)


  
  
      
    ) dbt_internal_test