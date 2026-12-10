{# Grain: one row per permit (its current state). Three role-playing dates share dim_date:
   filing, issuance and expiration. A date that is missing or outside the calendar is the Unknown date (-1). #}
with src as (
    select
        p.*,
        {{ date_key('p.filing_date') }} as filing_date_key,
        {{ date_key('p.issuance_date') }} as issuance_date_key,
        {{ date_key('p.expiration_date') }} as expiration_date_key
    from {{ source('silver', 'permits') }} as p
)

select
    src.permit_si_no,
    src.filing_date_key,
    src.issuance_date_key,
    src.expiration_date_key,
    coalesce(b.borough_key, -1) as borough_key,
    {{ permit_type_key('src.job_type', 'src.permit_type', 'src.permit_subtype', 'src.work_type') }} as permit_type_key,
    src.permit_status,
    src.is_deleted,
    1 as permit_count,
    case when src.filing_date_key <> -1 and src.issuance_date_key <> -1 then datediff(src.issuance_date, src.filing_date) end as days_to_issue,
    src.latitude,
    src.longitude
from src
left join {{ ref('dim_borough') }} as b on b.borough_name = src.borough
