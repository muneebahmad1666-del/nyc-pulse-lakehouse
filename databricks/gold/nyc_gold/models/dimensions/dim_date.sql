{# Calendar dimension, one row per day, plus the Unknown member (-1) that facts use for a missing date. #}
with days as (
    select explode(sequence(to_date('{{ var("date_start") }}'), to_date('{{ var("date_end") }}'), interval 1 day)) as full_date
)

select
    cast(date_format(full_date, 'yyyyMMdd') as int) as date_key,
    full_date,
    year(full_date) as calendar_year,
    quarter(full_date) as calendar_quarter,
    month(full_date) as calendar_month,
    date_format(full_date, 'MMMM') as month_name,
    date_format(full_date, 'yyyy-MM') as year_month,
    dayofmonth(full_date) as day_of_month,
    dayofweek(full_date) as day_of_week,            -- 1 = Sunday ... 7 = Saturday
    date_format(full_date, 'EEEE') as day_name,
    dayofweek(full_date) in (1, 7) as is_weekend
from days

union all

select
    -1, cast(null as date), cast(null as int), cast(null as int), cast(null as int),
    'Unknown', 'Unknown', cast(null as int), cast(null as int), 'Unknown', false
