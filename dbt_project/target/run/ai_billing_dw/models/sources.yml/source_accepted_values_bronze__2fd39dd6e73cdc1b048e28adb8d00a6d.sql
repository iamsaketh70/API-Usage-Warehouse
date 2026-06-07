
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    

with all_values as (

    select
        status_code as value_field,
        count(*) as n_records

    from "warehouse"."main"."bronze_request_logs"
    group by status_code

)

select *
from all_values
where value_field not in (
    '200','400','422','429','500'
)



  
  
      
    ) dbt_internal_test