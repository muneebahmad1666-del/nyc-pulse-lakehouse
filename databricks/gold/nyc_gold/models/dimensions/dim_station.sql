{# Citi Bike stations, from both ends of every trip. Coordinates are the median of the trip coordinates, which is
   robust against the odd 0,0 position. station_key is the station id itself (text); -1 = Unknown. #}
with ends as (
    select start_station_id as station_id, start_station_name as station_name, start_lat as lat, start_lng as lng
    from {{ source('silver', 'citibike_trips') }}
    where start_station_id is not null
    union all
    select end_station_id, end_station_name, end_lat, end_lng
    from {{ source('silver', 'citibike_trips') }}
    where end_station_id is not null
)

select
    station_id as station_key,
    coalesce(max(station_name), 'Unknown') as station_name,
    percentile_approx(lat, 0.5) as latitude,
    percentile_approx(lng, 0.5) as longitude
from ends
group by station_id

union all

select '-1', 'Unknown', cast(null as double), cast(null as double)
