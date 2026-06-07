
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select report_date
from "warehouse"."main_gold"."gold_model_usage_report"
where report_date is null



  
  
      
    ) dbt_internal_test