



select
    1
from "warehouse"."main_gold"."gold_daily_billing"

where not(total_cost_usd >= 0)

