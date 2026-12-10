{# Grain: month x borough. The permit pipeline: permits filed, permits issued and how long issuing took.
   Deleted permits are counted on their own and are not in filed or issued.
   Permits with no filing (or issuance) date are left out of that column's month. #}
with filed as (
    select
        d.year_month,
        p.borough_key,
        sum(case when not p.is_deleted then p.permit_count else 0 end) as permits_filed,
        sum(case when p.is_deleted then p.permit_count else 0 end) as permits_deleted
    from {{ ref('fact_permits') }} as p
    inner join {{ ref('dim_date') }} as d on d.date_key = p.filing_date_key
    where p.filing_date_key <> -1
    group by d.year_month, p.borough_key
),

issued as (
    select
        d.year_month,
        p.borough_key,
        sum(p.permit_count) as permits_issued,
        avg(case when p.days_to_issue >= 0 then p.days_to_issue end) as avg_days_to_issue
    from {{ ref('fact_permits') }} as p
    inner join {{ ref('dim_date') }} as d on d.date_key = p.issuance_date_key
    where p.issuance_date_key <> -1 and not p.is_deleted
    group by d.year_month, p.borough_key
),

spine as (
    select year_month, borough_key from filed
    union
    select year_month, borough_key from issued
)

select
    spine.year_month,
    spine.borough_key,
    b.borough_name,
    coalesce(filed.permits_filed, 0) as permits_filed,
    coalesce(filed.permits_deleted, 0) as permits_deleted,
    coalesce(issued.permits_issued, 0) as permits_issued,
    issued.avg_days_to_issue
from spine
inner join {{ ref('dim_borough') }} as b on b.borough_key = spine.borough_key
left join filed on filed.year_month = spine.year_month and filed.borough_key = spine.borough_key
left join issued on issued.year_month = spine.year_month and issued.borough_key = spine.borough_key
