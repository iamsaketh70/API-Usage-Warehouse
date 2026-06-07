
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select billing_date
from "warehouse"."main_gold"."gold_daily_billing"
where billing_date is null



  
  
      
    ) dbt_internal_test