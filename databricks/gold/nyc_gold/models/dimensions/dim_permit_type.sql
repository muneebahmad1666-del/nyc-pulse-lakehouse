{# DOB permit job type, permit type, subtype and work type. -1 = all missing. #}
select
    {{ permit_type_key('job_type', 'permit_type', 'permit_subtype', 'work_type') }} as permit_type_key,
    coalesce(job_type, 'Unknown') as job_type,
    coalesce(permit_type, 'Unknown') as permit_type,
    coalesce(permit_subtype, 'Unknown') as permit_subtype,
    coalesce(work_type, 'Unknown') as work_type
from {{ source('silver', 'permits') }}
where job_type is not null or permit_type is not null or permit_subtype is not null or work_type is not null  {# all missing = the Unknown member below #}
group by job_type, permit_type, permit_subtype, work_type

union all

select '-1', 'Unknown', 'Unknown', 'Unknown', 'Unknown'
