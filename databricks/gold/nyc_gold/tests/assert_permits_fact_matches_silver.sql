{# Reconciliation: one fact row per silver permit, and the deleted ones are still flagged, not lost. #}
with silver as (
    select count(*) as permits, count_if(is_deleted) as deleted
    from {{ source('silver', 'permits') }}
),

gold as (
    select count(*) as permits, count_if(is_deleted) as deleted
    from {{ ref('fact_permits') }}
)

select silver.permits as permits_silver, gold.permits as permits_gold,
       silver.deleted as deleted_silver, gold.deleted as deleted_gold
from silver cross join gold
where silver.permits <> gold.permits or silver.deleted <> gold.deleted
