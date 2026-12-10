{# TLC taxi zones. Every location id seen in the trips gets a row (so no trip can point at a missing zone);
   names and boroughs come from the taxi_zone_lookup seed, and stay Unknown until that seed is filled. #}
with seen as (
    select pu_location_id as location_id from {{ source('silver', 'tlc_trips') }} where pu_location_id is not null group by pu_location_id
    union
    select do_location_id as location_id from {{ source('silver', 'tlc_trips') }} where do_location_id is not null group by do_location_id
),

lookup as (
    select cast(LocationID as int) as location_id, Borough as borough_name, Zone as zone_name, service_zone
    from {{ ref('taxi_zone_lookup') }}
),

ids as (
    select location_id from seen
    union
    select location_id from lookup
)

select
    ids.location_id as zone_key,
    coalesce(lookup.zone_name, 'Unknown') as zone_name,
    coalesce(lookup.service_zone, 'Unknown') as service_zone,
    coalesce(borough.borough_key, -1) as borough_key
from ids
left join lookup on lookup.location_id = ids.location_id
left join {{ ref('dim_borough') }} as borough on borough.borough_name = lookup.borough_name

union all

select -1, 'Unknown', 'Unknown', -1
