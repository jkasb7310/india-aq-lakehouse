-- Fails if a reading still sits at an instrument ceiling after cleaning
select *
from {{ ref('stg_station_hour') }}
where pm2_5 >= 1000 or pm10 >= 1000 or no2 >= 500 or so2 >= 500 or co >= 500 or o3 >= 500
