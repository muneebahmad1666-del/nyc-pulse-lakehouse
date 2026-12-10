{# Reconciliation: every silver ride is counted exactly once in the fact, month by month, and the durations add up. #}
with silver as (
    select _month as year_month, count(*) as rows_silver, coalesce(sum(duration_seconds), 0) as seconds_silver
    from {{ source('silver', 'citibike_trips') }}
    where _month >= '{{ var("reconcile_from_month") }}'
    group by _month
),

gold as (
    select year_month, sum(trips) as rows_gold, coalesce(sum(total_duration_seconds), 0) as seconds_gold
    from {{ ref('fact_citibike_trips_daily') }}
    where year_month >= '{{ var("reconcile_from_month") }}'
    group by year_month
)

select coalesce(silver.year_month, gold.year_month) as year_month,
       silver.rows_silver, gold.rows_gold, silver.seconds_silver, gold.seconds_gold
from silver
full outer join gold on gold.year_month = silver.year_month
where coalesce(silver.rows_silver, 0) <> coalesce(gold.rows_gold, 0)
   or coalesce(silver.seconds_silver, 0) <> coalesce(gold.seconds_gold, 0)
