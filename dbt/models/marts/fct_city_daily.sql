-- Daily air quality per city, averaged across all its stations
with daily as (
    select
        city,
        state,
        reading_date,
        avg(pm2_5) as avg_pm2_5,
        avg(pm10)  as avg_pm10,
        avg(no2)   as avg_no2,
        avg(aqi)   as avg_aqi,
        max(aqi)   as max_aqi,
        count(*)   as station_hours,
        count(distinct station_id) as stations_reporting
    from {{ ref('stg_station_hour') }}
    group by city, state, reading_date
)
select
    *,
    case
        when avg_aqi is null then null
        when avg_aqi <= 50  then 'Good'
        when avg_aqi <= 100 then 'Satisfactory'
        when avg_aqi <= 200 then 'Moderate'
        when avg_aqi <= 300 then 'Poor'
        when avg_aqi <= 400 then 'Very Poor'
        else 'Severe'
    end as daily_aqi_bucket
from daily
