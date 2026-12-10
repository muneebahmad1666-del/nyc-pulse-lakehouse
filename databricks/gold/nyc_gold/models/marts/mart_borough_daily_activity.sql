{# DRILL-ACROSS: three different facts (311, permits, taxi trips) put side by side, because they share the
   conformed dimensions dim_date and dim_borough (the taxis through dim_zone). Grain: day x borough.
   Citi Bike has no borough in silver, so it is not part of this mart. #}
with requests as (
    select date_key, borough_key, sum(requests) as requests_311
    from {{ ref('fact_311_requests_daily') }}
    group by date_key, borough_key
),

permits as (
    select issuance_date_key as date_key, borough_key, sum(permit_count) as permits_issued
    from {{ ref('fact_permits') }}
    where not is_deleted
    group by issuance_date_key, borough_key
),

trips as (
    select f.date_key, z.borough_key, sum(f.trips) as taxi_trips
    from {{ ref('fact_tlc_trips_daily') }} as f
    left join {{ ref('dim_zone') }} as z on z.zone_key = f.pickup_zone_key
    group by f.date_key, z.borough_key
),

spine as (
    select date_key, borough_key from requests
    union
    select date_key, borough_key from permits
    union
    select date_key, borough_key from trips
)

select
    spine.date_key,
    spine.borough_key,
    coalesce(requests.requests_311, 0) as requests_311,
    coalesce(permits.permits_issued, 0) as permits_issued,
    coalesce(trips.taxi_trips, 0) as taxi_trips
from spine
left join requests on requests.date_key = spine.date_key and requests.borough_key = spine.borough_key
left join permits on permits.date_key = spine.date_key and permits.borough_key = spine.borough_key
left join trips on trips.date_key = spine.date_key and trips.borough_key = spine.borough_key
