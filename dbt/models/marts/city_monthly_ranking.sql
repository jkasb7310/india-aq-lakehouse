-- Monthly city league table: rank 1 = most polluted city that month
with monthly as (
    select
        city,
        {{ dbt.date_trunc('month', 'reading_date') }} as month,
        avg(avg_aqi)   as avg_aqi,
        avg(avg_pm2_5) as avg_pm2_5,
        sum(case when daily_aqi_bucket in ('Poor', 'Very Poor', 'Severe') then 1 else 0 end) as unhealthy_days,
        count(*) as days_reported
    from {{ ref('fct_city_daily') }}
    where avg_aqi is not null
    group by 1, 2
)
select
    *,
    rank() over (partition by month order by avg_aqi desc) as pollution_rank
from monthly
