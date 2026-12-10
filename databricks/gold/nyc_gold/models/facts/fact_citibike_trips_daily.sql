{# Grain: one row per day x start station x rider type x bike type.
   Incremental by month, like fact_tlc_trips_daily. #}
{{ config(
    materialized='incremental',
    incremental_strategy='replace_where',
    incremental_predicates=["year_month >= '" ~ var('from_month') ~ "'"],
    partition_by=['year_month']
) }}

select
    {{ date_key('to_date(started_at)') }} as date_key,
    coalesce(start_station_id, '-1') as start_station_key,
    coalesce(rider_type, 'unknown') as rider_type,
    coalesce(bike_type, 'unknown') as bike_type,
    _month as year_month,
    count(*) as trips,
    sum(duration_seconds) as total_duration_seconds
from {{ source('silver', 'citibike_trips') }}
{% if is_incremental() %}
where _month >= '{{ var("from_month") }}'
{% endif %}
group by
    {{ date_key('to_date(started_at)') }},
    coalesce(start_station_id, '-1'),
    coalesce(rider_type, 'unknown'),
    coalesce(bike_type, 'unknown'),
    _month
