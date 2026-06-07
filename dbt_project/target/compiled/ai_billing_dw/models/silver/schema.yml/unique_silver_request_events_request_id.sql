
    
    

select
    request_id as unique_field,
    count(*) as n_records

from "warehouse"."main_silver"."silver_request_events"
where request_id is not null
group by request_id
having count(*) > 1


