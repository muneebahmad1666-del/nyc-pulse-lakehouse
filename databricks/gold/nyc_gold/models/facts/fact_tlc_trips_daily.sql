{# Grain: one row per day x TLC service x pickup zone.
   Incremental: only the months from var('from_month') on are replaced (dbt run --vars '{from_month: 2026-09}'). #}
{{ config(
    materialized='incremental',
    incremental_strategy='replace_where',
    incremental_predicates=["year_month >= '" ~ var('from_month') ~ "'"],
    partition_by=['year_month']
) }}

with daily as (
    select
        service,
        trip_date,
        coalesce(pu_location_id, -1) as pickup_zone_key,
        _month as year_month,
        count(*) as trips,
        count(dropoff_ts) as trips_with_duration,
        sum(case when dropoff_ts is not null then cast(unix_timestamp(dropoff_ts) - unix_timestamp(pickup_ts) as double) / 60 end) as total_duration_minutes
    from {{ source('silver', 'tlc_trips') }}
    where trip_date is not null
    {% if is_incremental() %}
      and _month >= '{{ var("from_month") }}'
    {% endif %}
    group by service, trip_date, coalesce(pu_location_id, -1), _month
)

select
    {{ date_key('daily.trip_date') }} as date_key,
    coalesce(svc.service_key, -1) as service_key,
    daily.pickup_zone_key,
    daily.year_month,
    daily.trips,
    daily.trips_with_duration,
    coalesce(daily.total_duration_minutes, cast(0 as double)) as total_duration_minutes
from daily
left join {{ ref('dim_service') }} as svc on svc.service_name = daily.service
