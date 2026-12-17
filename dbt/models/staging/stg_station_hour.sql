-- One row per station per hour, typed and with a calendar date
select
    station_id,
    station_name,
    city,
    state,
    cast(reading_ts_ist as timestamp) as reading_ts_ist,
    cast(cast(reading_ts_ist as timestamp) as date) as reading_date,
    pm2_5, pm10, no2, so2, co, o3,
    aqi,
    aqi_bucket,
    dq_aqi_fixed,
    dq_saturated_count
from {{ source('aq_raw', 'station_hour') }}
