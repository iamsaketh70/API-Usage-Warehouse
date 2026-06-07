
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select model_name
from "warehouse"."main_gold"."gold_model_usage_report"
where model_name is null



  
  
      
    ) dbt_internal_test