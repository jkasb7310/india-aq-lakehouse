-- Fails if any AQI survived outside the CPCB 0 to 500 scale
select *
from {{ ref('stg_station_hour') }}
where aqi < 0 or aqi > 500
