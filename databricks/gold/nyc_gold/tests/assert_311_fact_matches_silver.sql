{# Reconciliation: all silver 311 requests and all closed ones are in the fact. Returns a row only when they differ. #}
with silver as (
    select count(*) as requests, count(closed_date) as closed_requests
    from {{ source('silver', 'nyc311') }}
),

gold as (
    select coalesce(sum(requests), 0) as requests, coalesce(sum(closed_requests), 0) as closed_requests
    from {{ ref('fact_311_requests_daily') }}
)

select silver.requests as requests_silver, gold.requests as requests_gold,
       silver.closed_requests as closed_silver, gold.closed_requests as closed_gold
from silver cross join gold
where silver.requests <> gold.requests or silver.closed_requests <> gold.closed_requests
