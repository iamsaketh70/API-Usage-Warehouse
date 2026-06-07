



select
    1
from "warehouse"."main_silver"."silver_request_events"

where not(total_cost_usd >= 0)

