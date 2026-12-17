-- Fails if any city has more than one row for the same day
select city, reading_date, count(*) as n
from {{ ref('fct_city_daily') }}
group by city, reading_date
having count(*) > 1
