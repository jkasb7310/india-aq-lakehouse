-- Data completeness per station: share of hours with a valid PM2.5 and AQI
select
    station_id,
    station_name,
    city,
    min(reading_date) as first_day,
    max(reading_date) as last_day,
    count(*) as hours_loaded,
    round(100.0 * count(pm2_5) / count(*), 1) as pm2_5_coverage_pct,
    round(100.0 * count(aqi) / count(*), 1)   as aqi_coverage_pct,
    sum(case when dq_aqi_fixed then 1 else 0 end) as aqi_values_fixed,
    sum(dq_saturated_count) as saturated_values_nulled
from {{ ref('stg_station_hour') }}
group by station_id, station_name, city
