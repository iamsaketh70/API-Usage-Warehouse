
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    

select
    change_id as unique_field,
    count(*) as n_records

from "warehouse"."main"."bronze_subscription_changes"
where change_id is not null
group by change_id
having count(*) > 1



  
  
      
    ) dbt_internal_test