{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='observation_id',
        schema='CURATED',
        alias='WEATHER_OBSERVATIONS'
    )
}}

-- Grain: one typed observation per city, local time, and UTC offset.
-- The offset distinguishes repeated local times when daylight saving ends.
-- The newest raw event wins when separate runs contain the same observation.

select
    sha2(
        concat_ws(
            '|',
            city,
            payload:current.time::varchar,
            payload:utc_offset_seconds::varchar
        ),
        256
    ) as observation_id,
    city,
    try_to_timestamp_ntz(payload:current.time::varchar) as local_observed_at,
    dateadd(
        'second',
        -try_to_number(payload:utc_offset_seconds::varchar),
        try_to_timestamp_ntz(payload:current.time::varchar)
    ) as observed_at_utc,
    try_to_date(payload:current.time::varchar) as local_observation_date,
    payload:timezone::varchar as timezone,
    try_to_number(payload:utc_offset_seconds::varchar)::integer
        as utc_offset_seconds,
    try_to_double(payload:current.temperature_2m::varchar)
        as current_temperature_c,
    try_to_double(payload:daily.temperature_2m_min[0]::varchar)
        as forecast_min_temperature_c,
    try_to_double(payload:daily.temperature_2m_max[0]::varchar)
        as forecast_max_temperature_c,
    try_to_double(payload:current.wind_speed_10m::varchar) as wind_speed_kmh,
    try_to_double(payload:current.wind_direction_10m::varchar)
        as wind_direction_degrees,
    raw_event_id,
    fetched_at,
    airflow_run_id,
    source
from {{ source('raw', 'weather_api_events') }}
where source = 'open-meteo'
  and city is not null
  and payload:timezone::varchar is not null
  and try_to_number(payload:utc_offset_seconds::varchar) between -50400 and 50400
  and try_to_timestamp_ntz(payload:current.time::varchar) is not null
  and try_to_double(payload:current.temperature_2m::varchar) between -100 and 70
  and try_to_double(payload:daily.temperature_2m_min[0]::varchar)
      between -100 and 70
  and try_to_double(payload:daily.temperature_2m_max[0]::varchar)
      between -100 and 70
  and try_to_double(payload:daily.temperature_2m_min[0]::varchar)
      <= try_to_double(payload:daily.temperature_2m_max[0]::varchar)
  and try_to_double(payload:current.wind_speed_10m::varchar) >= 0
  and try_to_double(payload:current.wind_direction_10m::varchar) between 0 and 360
qualify row_number() over (
    partition by
        city,
        payload:current.time::varchar,
        payload:utc_offset_seconds::varchar
    order by fetched_at desc, raw_event_id desc
) = 1
