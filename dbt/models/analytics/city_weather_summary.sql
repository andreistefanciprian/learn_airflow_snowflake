{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key=['city', 'local_observation_date'],
        schema='ANALYTICS',
        alias='CITY_WEATHER_SUMMARY'
    )
}}

-- Grain: one row per city and local calendar date.
-- Forecast bounds are the latest values because a forecast can change.

select
    city,
    local_observation_date,
    max_by(timezone, observed_at_utc) as timezone,
    count(*) as observation_count,
    min(local_observed_at) as first_observed_at,
    max(local_observed_at) as last_observed_at,
    avg(current_temperature_c) as avg_current_temperature_c,
    min(current_temperature_c) as min_current_temperature_c,
    max(current_temperature_c) as max_current_temperature_c,
    max_by(current_temperature_c, observed_at_utc) as latest_temperature_c,
    max_by(forecast_min_temperature_c, observed_at_utc)
        as latest_forecast_min_c,
    max_by(forecast_max_temperature_c, observed_at_utc)
        as latest_forecast_max_c,
    avg(wind_speed_kmh) as avg_wind_speed_kmh,
    max(wind_speed_kmh) as max_wind_speed_kmh,
    max_by(wind_direction_degrees, local_observed_at)
        as latest_wind_direction_degrees,
    max(fetched_at) as latest_fetched_at,
    current_timestamp() as updated_at
from {{ ref('weather_observations') }}
group by city, local_observation_date
