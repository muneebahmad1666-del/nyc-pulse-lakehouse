{# Grain: month x start station. Trips, who rode (member or casual) and the busiest stations
   (trips_rank_in_month: 1 = the busiest station of that month). #}
with monthly as (
    select
        year_month,
        start_station_key,
        sum(trips) as trips,
        sum(case when rider_type = 'member' then trips else 0 end) as member_trips,
        sum(case when rider_type = 'casual' then trips else 0 end) as casual_trips,
        sum(case when rider_type = 'unknown' then trips else 0 end) as unknown_rider_trips,
        coalesce(sum(total_duration_seconds), 0) as total_duration_seconds
    from {{ ref('fact_citibike_trips_daily') }}
    group by year_month, start_station_key
)

select
    m.year_month,
    m.start_station_key,
    s.station_name,
    s.latitude,
    s.longitude,
    m.trips,
    m.member_trips,
    m.casual_trips,
    m.unknown_rider_trips,
    m.total_duration_seconds,
    m.total_duration_seconds / m.trips as avg_duration_seconds,
    rank() over (partition by m.year_month order by m.trips desc) as trips_rank_in_month
from monthly as m
inner join {{ ref('dim_station') }} as s on s.station_key = m.start_station_key
