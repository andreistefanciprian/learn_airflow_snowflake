-- Migration-only test: it passes when the dbt model and the table maintained
-- by the existing Airflow MERGE contain exactly the same rows.

{% set comparison_columns %}
    observation_id,
    city,
    local_observed_at,
    observed_at_utc,
    local_observation_date,
    timezone,
    utc_offset_seconds,
    current_temperature_c,
    forecast_min_temperature_c,
    forecast_max_temperature_c,
    wind_speed_kmh,
    wind_direction_degrees,
    raw_event_id,
    fetched_at,
    airflow_run_id,
    source
{% endset %}

with legacy_minus_dbt as (
    select {{ comparison_columns }}
    from WEATHER_DB.CURATED.WEATHER_OBSERVATIONS

    minus

    select {{ comparison_columns }}
    from {{ ref('weather_observations') }}
),

dbt_minus_legacy as (
    select {{ comparison_columns }}
    from {{ ref('weather_observations') }}

    minus

    select {{ comparison_columns }}
    from WEATHER_DB.CURATED.WEATHER_OBSERVATIONS
)

select 'missing_from_dbt' as difference, *
from legacy_minus_dbt

union all

select 'missing_from_legacy' as difference, *
from dbt_minus_legacy
