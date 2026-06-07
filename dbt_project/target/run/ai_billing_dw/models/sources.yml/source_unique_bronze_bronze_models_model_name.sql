
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    

select
    model_name as unique_field,
    count(*) as n_records

from "warehouse"."main"."bronze_models"
where model_name is not null
group by model_name
having count(*) > 1



  
  
      
    ) dbt_internal_test