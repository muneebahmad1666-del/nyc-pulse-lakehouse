{{ config(severity='warn') }}
{# Dates outside the calendar (var date_start .. date_end) are turned into the Unknown date. This only WARNS and shows
   how many permits that touches: a few is normal, thousands means the calendar range needs widening. #}
select count(*) as permits_with_a_date_outside_the_calendar
from {{ source('silver', 'permits') }} as s
inner join {{ ref('fact_permits') }} as f on f.permit_si_no = s.permit_si_no
where (s.filing_date is not null and f.filing_date_key = -1)
   or (s.issuance_date is not null and f.issuance_date_key = -1)
   or (s.expiration_date is not null and f.expiration_date_key = -1)
having count(*) > 0
