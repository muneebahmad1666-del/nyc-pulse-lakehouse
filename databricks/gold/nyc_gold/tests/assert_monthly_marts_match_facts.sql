{# The four monthly marts must lose nothing from the facts they summarise (rows with no date are out of every
   monthly mart on purpose, so they are left out of the fact totals too). Returns the measures that differ. #}
with checks as (
    select '311 mart: requests' as measure,
           (select coalesce(sum(requests), 0) from {{ ref('mart_311_resolution_by_borough_month') }}) as mart_total,
           (select coalesce(sum(requests), 0) from {{ ref('fact_311_requests_daily') }} where date_key <> -1) as fact_total
    union all
    select '311 mart: closed requests',
           (select coalesce(sum(closed_requests), 0) from {{ ref('mart_311_resolution_by_borough_month') }}),
           (select coalesce(sum(closed_requests), 0) from {{ ref('fact_311_requests_daily') }} where date_key <> -1)
    union all
    select 'permit mart: filed',
           (select coalesce(sum(permits_filed), 0) from {{ ref('mart_permit_pipeline_month') }}),
           (select count(*) from {{ ref('fact_permits') }} where filing_date_key <> -1 and not is_deleted)
    union all
    select 'permit mart: deleted',
           (select coalesce(sum(permits_deleted), 0) from {{ ref('mart_permit_pipeline_month') }}),
           (select count(*) from {{ ref('fact_permits') }} where filing_date_key <> -1 and is_deleted)
    union all
    select 'permit mart: issued',
           (select coalesce(sum(permits_issued), 0) from {{ ref('mart_permit_pipeline_month') }}),
           (select count(*) from {{ ref('fact_permits') }} where issuance_date_key <> -1 and not is_deleted)
    union all
    select 'citibike mart: trips',
           (select coalesce(sum(trips), 0) from {{ ref('mart_citibike_station_month') }}),
           (select coalesce(sum(trips), 0) from {{ ref('fact_citibike_trips_daily') }})
    union all
    select 'city summary: 311',
           (select coalesce(sum(requests_311), 0) from {{ ref('mart_city_monthly_summary') }}),
           (select coalesce(sum(requests), 0) from {{ ref('fact_311_requests_daily') }} where date_key <> -1)
    union all
    select 'city summary: permits filed',
           (select coalesce(sum(permits_filed), 0) from {{ ref('mart_city_monthly_summary') }}),
           (select count(*) from {{ ref('fact_permits') }} where filing_date_key <> -1 and not is_deleted)
    union all
    select 'city summary: permits issued',
           (select coalesce(sum(permits_issued), 0) from {{ ref('mart_city_monthly_summary') }}),
           (select count(*) from {{ ref('fact_permits') }} where issuance_date_key <> -1 and not is_deleted)
    union all
    select 'city summary: taxi trips',
           (select coalesce(sum(taxi_trips), 0) from {{ ref('mart_city_monthly_summary') }}),
           (select coalesce(sum(trips), 0) from {{ ref('fact_tlc_trips_daily') }})
    union all
    select 'city summary: citibike trips',
           (select coalesce(sum(citibike_trips), 0) from {{ ref('mart_city_monthly_summary') }}),
           (select coalesce(sum(trips), 0) from {{ ref('fact_citibike_trips_daily') }})
)

select * from checks where mart_total <> fact_total
