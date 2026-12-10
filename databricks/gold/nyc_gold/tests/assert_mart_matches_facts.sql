{# The drill-across mart must lose nothing from the facts it combines. Returns the measures that differ. #}
with checks as (
    select 'requests_311' as measure,
           (select coalesce(sum(requests_311), 0) from {{ ref('mart_borough_daily_activity') }}) as mart_total,
           (select coalesce(sum(requests), 0) from {{ ref('fact_311_requests_daily') }}) as fact_total
    union all
    select 'permits_issued',
           (select coalesce(sum(permits_issued), 0) from {{ ref('mart_borough_daily_activity') }}),
           (select coalesce(sum(permit_count), 0) from {{ ref('fact_permits') }} where not is_deleted)
    union all
    select 'taxi_trips',
           (select coalesce(sum(taxi_trips), 0) from {{ ref('mart_borough_daily_activity') }}),
           (select coalesce(sum(trips), 0) from {{ ref('fact_tlc_trips_daily') }})
)

select * from checks where mart_total <> fact_total
