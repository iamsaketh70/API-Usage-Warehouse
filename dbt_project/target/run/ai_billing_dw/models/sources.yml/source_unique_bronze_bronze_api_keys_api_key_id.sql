
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    

select
    api_key_id as unique_field,
    count(*) as n_records

from "warehouse"."main"."bronze_api_keys"
where api_key_id is not null
group by api_key_id
having count(*) > 1



  
  
      
    ) dbt_internal_test