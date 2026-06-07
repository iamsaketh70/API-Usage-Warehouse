
    
    

select
    model_name as unique_field,
    count(*) as n_records

from "warehouse"."main"."bronze_models"
where model_name is not null
group by model_name
having count(*) > 1


