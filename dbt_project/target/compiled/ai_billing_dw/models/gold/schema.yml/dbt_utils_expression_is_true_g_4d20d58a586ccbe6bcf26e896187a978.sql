



select
    1
from "warehouse"."main_gold"."gold_model_usage_report"

where not(error_rate BETWEEN 0 AND 1)

