
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  



select
    1
from "warehouse"."main_gold"."gold_platform_kpis"

where not(daily_active_users > 0)


  
  
      
    ) dbt_internal_test