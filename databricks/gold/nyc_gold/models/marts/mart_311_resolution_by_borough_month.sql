{# Grain: month x borough. How many 311 requests, how many got closed, and how long that took.
   Requests with no created date are left out (they have no month). #}
select
    d.year_month,
    f.borough_key,
    b.borough_name,
    sum(f.requests) as requests,
    sum(f.closed_requests) as closed_requests,
    sum(f.closed_requests) / sum(f.requests) as closed_rate,
    sum(f.total_resolution_hours) as total_resolution_hours,
    case when sum(f.closed_requests) > 0 then sum(f.total_resolution_hours) / sum(f.closed_requests) end as avg_resolution_hours
from {{ ref('fact_311_requests_daily') }} as f
inner join {{ ref('dim_date') }} as d on d.date_key = f.date_key
inner join {{ ref('dim_borough') }} as b on b.borough_key = f.borough_key
where f.date_key <> -1
group by d.year_month, f.borough_key, b.borough_name
