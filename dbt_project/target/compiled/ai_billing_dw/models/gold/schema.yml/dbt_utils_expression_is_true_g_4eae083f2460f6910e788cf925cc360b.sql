



select
    1
from "warehouse"."main_gold"."gold_platform_kpis"

where not(daily_active_users > 0)

