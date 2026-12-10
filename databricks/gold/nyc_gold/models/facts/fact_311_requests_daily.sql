{# Grain: one row per day the request was created x borough x complaint type. #}
with daily as (
    select
        to_date(created_date) as created_day,
        borough,
        agency,
        complaint_type,
        count(*) as requests,
        count(closed_date) as closed_requests,
        sum(case when closed_date is not null then cast(unix_timestamp(closed_date) - unix_timestamp(created_date) as double) / 3600 end) as total_resolution_hours
    from {{ source('silver', 'nyc311') }}
    group by to_date(created_date), borough, agency, complaint_type
)

select
    {{ date_key('daily.created_day') }} as date_key,
    coalesce(b.borough_key, -1) as borough_key,
    {{ complaint_key('daily.agency', 'daily.complaint_type') }} as complaint_key,
    daily.requests,
    daily.closed_requests,
    coalesce(daily.total_resolution_hours, cast(0 as double)) as total_resolution_hours
from daily
left join {{ ref('dim_borough') }} as b on b.borough_name = daily.borough
