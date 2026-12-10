{# 311 agency + complaint type. -1 = both missing. #}
select
    {{ complaint_key('agency', 'complaint_type') }} as complaint_key,
    coalesce(agency, 'Unknown') as agency,
    coalesce(max(agency_name), 'Unknown') as agency_name,
    coalesce(complaint_type, 'Unknown') as complaint_type
from {{ source('silver', 'nyc311') }}
where agency is not null or complaint_type is not null  {# both missing = the Unknown member below #}
group by agency, complaint_type

union all

select '-1', 'Unknown', 'Unknown', 'Unknown'
