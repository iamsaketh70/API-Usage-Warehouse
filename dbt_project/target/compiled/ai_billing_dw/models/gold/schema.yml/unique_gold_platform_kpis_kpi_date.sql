
    
    

select
    kpi_date as unique_field,
    count(*) as n_records

from "warehouse"."main_gold"."gold_platform_kpis"
where kpi_date is not null
group by kpi_date
having count(*) > 1


