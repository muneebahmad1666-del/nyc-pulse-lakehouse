{# Grain: month (the whole city). One row per month with the size of every source side by side:
   311, permits, taxis and Citi Bike. Built from the facts, through the conformed dim_date. #}
with requests as (
    select d.year_month, sum(f.requests) as requests_311, sum(f.closed_requests) as requests_311_closed
    from {{ ref('fact_311_requests_daily') }} as f
    inner join {{ ref('dim_date') }} as d on d.date_key = f.date_key
    where f.date_key <> -1
    group by d.year_month
),

filed as (
    select d.year_month, sum(p.permit_count) as permits_filed
    from {{ ref('fact_permits') }} as p
    inner join {{ ref('dim_date') }} as d on d.date_key = p.filing_date_key
    where p.filing_date_key <> -1 and not p.is_deleted
    group by d.year_month
),

issued as (
    select d.year_month, sum(p.permit_count) as permits_issued
    from {{ ref('fact_permits') }} as p
    inner join {{ ref('dim_date') }} as d on d.date_key = p.issuance_date_key
    where p.issuance_date_key <> -1 and not p.is_deleted
    group by d.year_month
),

taxi as (
    select year_month, sum(trips) as taxi_trips, sum(trips_with_duration) as taxi_trips_with_duration,
           sum(total_duration_minutes) as taxi_total_minutes
    from {{ ref('fact_tlc_trips_daily') }}
    group by year_month
),

bike as (
    select year_month, sum(trips) as citibike_trips, coalesce(sum(total_duration_seconds), 0) as citibike_total_seconds
    from {{ ref('fact_citibike_trips_daily') }}
    group by year_month
),

months as (
    select year_month from requests
    union select year_month from filed
    union select year_month from issued
    union select year_month from taxi
    union select year_month from bike
)

select
    months.year_month,
    coalesce(requests.requests_311, 0) as requests_311,
    coalesce(requests.requests_311_closed, 0) as requests_311_closed,
    coalesce(filed.permits_filed, 0) as permits_filed,
    coalesce(issued.permits_issued, 0) as permits_issued,
    coalesce(taxi.taxi_trips, 0) as taxi_trips,
    taxi.taxi_total_minutes / nullif(taxi.taxi_trips_with_duration, 0) as avg_taxi_trip_minutes,
    coalesce(bike.citibike_trips, 0) as citibike_trips,
    bike.citibike_total_seconds / 60 / nullif(bike.citibike_trips, 0) as avg_citibike_trip_minutes
from months
left join requests on requests.year_month = months.year_month
left join filed on filed.year_month = months.year_month
left join issued on issued.year_month = months.year_month
left join taxi on taxi.year_month = months.year_month
left join bike on bike.year_month = months.year_month
