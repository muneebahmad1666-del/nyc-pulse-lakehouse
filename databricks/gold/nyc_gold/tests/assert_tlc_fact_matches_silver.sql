{# Reconciliation: every silver trip with a date is counted exactly once in the fact, month by month.
   Returns the months that differ (a passing test returns no rows). #}
with silver as (
    select _month as year_month, count(*) as rows_silver
    from {{ source('silver', 'tlc_trips') }}
    where trip_date is not null and _month >= '{{ var("reconcile_from_month") }}'
    group by _month
),

gold as (
    select year_month, sum(trips) as rows_gold
    from {{ ref('fact_tlc_trips_daily') }}
    where year_month >= '{{ var("reconcile_from_month") }}'
    group by year_month
)

select coalesce(silver.year_month, gold.year_month) as year_month, silver.rows_silver, gold.rows_gold
from silver
full outer join gold on gold.year_month = silver.year_month
where coalesce(silver.rows_silver, 0) <> coalesce(gold.rows_gold, 0)
