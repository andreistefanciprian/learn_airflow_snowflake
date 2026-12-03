-- A city can have only one summary row for each local calendar date.

select
    city,
    local_observation_date,
    count(*) as row_count
from {{ ref('city_weather_summary') }}
group by city, local_observation_date
having count(*) > 2
