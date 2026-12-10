{% docs __overview__ %}
# NYC gold layer

The gold layer of the NYC pipeline: clean silver tables (permits, 311, Citi Bike, TLC taxis) turned into a
**fact constellation**, which is several fact tables that share the same conformed dimensions.

```
                        dim_date  (conformed: every fact)
 dim_zone -- fact_tlc_trips_daily        fact_citibike_trips_daily -- dim_station
    |         \
    |    dim_service
 dim_borough  (conformed: 311, permits, and the taxis through dim_zone)
    |            \
    |        fact_311_requests_daily -- dim_complaint_type
    |
    fact_permits -- dim_permit_type      mart_borough_daily_activity = 311 + permits + taxis

 monthly marts (built from the facts): 311 resolution, permit pipeline, Citi Bike stations, city summary
```

| Layer | Models |
|---|---|
| Dimensions | dim_date, dim_borough, dim_service, dim_zone, dim_station, dim_complaint_type, dim_permit_type |
| Facts | fact_tlc_trips_daily, fact_citibike_trips_daily, fact_311_requests_daily, fact_permits |
| Marts | mart_borough_daily_activity (drill-across on dim_date x dim_borough), mart_311_resolution_by_borough_month, mart_permit_pipeline_month, mart_citibike_station_month, mart_city_monthly_summary |

Rules that hold everywhere:

* Every dimension has an **Unknown member (-1)**, so a missing value never drops a fact row.
* Facts point at dimensions only through keys, and every key has a `relationships` test.
* Gold must equal silver: singular tests reconcile every fact with its silver table.
* The two big facts (TLC, Citi Bike) are incremental by month (`year_month`).

Silver is built by `nyc_silver.py`; this project only reads `<catalog>.silver.*` and writes `<catalog>.gold.*`.
{% enddocs %}

{% docs date_key %}
Key of `dim_date`: the calendar day as an integer, `yyyymmdd` (for example 20251103). **-1** is the Unknown date: the
source has no date, or the date is outside the calendar (1980 to 2035 by default).
{% enddocs %}

{% docs borough_key %}
Key of `dim_borough`: 1 Bronx, 2 Brooklyn, 3 Manhattan, 4 Queens, 5 Staten Island. **-1** is Unknown (no borough in
the source, or a taxi zone that is not in the zone lookup seed).
{% enddocs %}

{% docs year_month %}
The month of the data as text, `yyyy-MM` (for example 2025-11). It is the partition column of the incremental facts
and what `var('from_month')` is compared with.
{% enddocs %}
