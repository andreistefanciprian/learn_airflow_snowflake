-- Migration-only test: compare business values with the Airflow-maintained
-- table. updated_at is intentionally excluded because each build sets it to
-- its own execution time.

{% set comparison_columns %}
    city,
    local_observation_date,
    timezone,
    observation_count,
    first_observed_at,
    last_observed_at,
    avg_current_temperature_c,
    min_current_temperature_c,
    max_current_temperature_c,
    latest_temperature_c,
    latest_forecast_min_c,
    latest_forecast_max_c,
    avg_wind_speed_kmh,
    max_wind_speed_kmh,
    latest_wind_direction_degrees,
    latest_fetched_at
{% endset %}

with legacy_minus_dbt as (
    select {{ comparison_columns }}
    from WEATHER_DB.ANALYTICS.CITY_WEATHER_SUMMARY

    minus

    select {{ comparison_columns }}
    from {{ ref('city_weather_summary') }}
),

dbt_minus_legacy as (
    select {{ comparison_columns }}
    from {{ ref('city_weather_summary') }}

    minus

    select {{ comparison_columns }}
    from WEATHER_DB.ANALYTICS.CITY_WEATHER_SUMMARY
)

select 'missing_from_dbt' as difference, *
from legacy_minus_dbt

union all

select 'missing_from_legacy' as difference, *
from dbt_minus_legacy
