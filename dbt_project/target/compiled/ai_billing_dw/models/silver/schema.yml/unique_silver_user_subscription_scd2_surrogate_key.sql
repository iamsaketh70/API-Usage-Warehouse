
    
    

select
    surrogate_key as unique_field,
    count(*) as n_records

from "warehouse"."main_silver"."silver_user_subscription_scd2"
where surrogate_key is not null
group by surrogate_key
having count(*) > 1


