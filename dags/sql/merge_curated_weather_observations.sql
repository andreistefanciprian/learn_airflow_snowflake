-- Grain: one typed observation per city, local time, and UTC offset. Including
-- the offset distinguishes repeated local times when daylight saving ends.
-- The newest raw event wins when separate runs receive the same observation.
MERGE INTO WEATHER_DB.CURATED.WEATHER_OBSERVATIONS AS target
USING (
    SELECT
        SHA2(CONCAT_WS('|', city, payload:current.time::VARCHAR,
                       payload:utc_offset_seconds::VARCHAR), 256) AS observation_id,
        city,
        TRY_TO_TIMESTAMP_NTZ(payload:current.time::VARCHAR) AS local_observed_at,
        DATEADD('second', -TRY_TO_NUMBER(payload:utc_offset_seconds::VARCHAR),
                TRY_TO_TIMESTAMP_NTZ(payload:current.time::VARCHAR)) AS observed_at_utc,
        TRY_TO_DATE(payload:current.time::VARCHAR) AS local_observation_date,
        payload:timezone::VARCHAR AS timezone,
        TRY_TO_NUMBER(payload:utc_offset_seconds::VARCHAR)::INTEGER AS utc_offset_seconds,
        TRY_TO_DOUBLE(payload:current.temperature_2m::VARCHAR) AS current_temperature_c,
        TRY_TO_DOUBLE(payload:daily.temperature_2m_min[0]::VARCHAR) AS forecast_min_temperature_c,
        TRY_TO_DOUBLE(payload:daily.temperature_2m_max[0]::VARCHAR) AS forecast_max_temperature_c,
        TRY_TO_DOUBLE(payload:current.wind_speed_10m::VARCHAR) AS wind_speed_kmh,
        TRY_TO_DOUBLE(payload:current.wind_direction_10m::VARCHAR) AS wind_direction_degrees,
        raw_event_id, fetched_at, airflow_run_id, source
    FROM WEATHER_DB.RAW.WEATHER_API_EVENTS
    WHERE source = 'open-meteo'
      AND city IS NOT NULL
      AND payload:timezone::VARCHAR IS NOT NULL
      AND TRY_TO_NUMBER(payload:utc_offset_seconds::VARCHAR) BETWEEN -50400 AND 50400
      AND TRY_TO_TIMESTAMP_NTZ(payload:current.time::VARCHAR) IS NOT NULL
      AND TRY_TO_DOUBLE(payload:current.temperature_2m::VARCHAR) BETWEEN -100 AND 70
      AND TRY_TO_DOUBLE(payload:daily.temperature_2m_min[0]::VARCHAR) BETWEEN -100 AND 70
      AND TRY_TO_DOUBLE(payload:daily.temperature_2m_max[0]::VARCHAR) BETWEEN -100 AND 70
      AND TRY_TO_DOUBLE(payload:daily.temperature_2m_min[0]::VARCHAR)
          <= TRY_TO_DOUBLE(payload:daily.temperature_2m_max[0]::VARCHAR)
      AND TRY_TO_DOUBLE(payload:current.wind_speed_10m::VARCHAR) >= 0
      AND TRY_TO_DOUBLE(payload:current.wind_direction_10m::VARCHAR) BETWEEN 0 AND 360
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY city, payload:current.time::VARCHAR,
                     payload:utc_offset_seconds::VARCHAR
        ORDER BY fetched_at DESC, raw_event_id DESC
    ) = 1
) AS source
ON target.observation_id = source.observation_id
WHEN MATCHED AND source.fetched_at >= target.fetched_at THEN UPDATE SET
    local_observed_at = source.local_observed_at,
    observed_at_utc = source.observed_at_utc,
    local_observation_date = source.local_observation_date,
    timezone = source.timezone,
    utc_offset_seconds = source.utc_offset_seconds,
    current_temperature_c = source.current_temperature_c,
    forecast_min_temperature_c = source.forecast_min_temperature_c,
    forecast_max_temperature_c = source.forecast_max_temperature_c,
    wind_speed_kmh = source.wind_speed_kmh,
    wind_direction_degrees = source.wind_direction_degrees,
    raw_event_id = source.raw_event_id, fetched_at = source.fetched_at,
    airflow_run_id = source.airflow_run_id, source = source.source
WHEN NOT MATCHED THEN INSERT (
    observation_id, city, local_observed_at, observed_at_utc,
    local_observation_date, timezone, utc_offset_seconds,
    current_temperature_c, forecast_min_temperature_c,
    forecast_max_temperature_c, wind_speed_kmh, wind_direction_degrees,
    raw_event_id, fetched_at, airflow_run_id, source
) VALUES (
    source.observation_id, source.city, source.local_observed_at,
    source.observed_at_utc, source.local_observation_date, source.timezone,
    source.utc_offset_seconds,
    source.current_temperature_c, source.forecast_min_temperature_c,
    source.forecast_max_temperature_c, source.wind_speed_kmh,
    source.wind_direction_degrees, source.raw_event_id, source.fetched_at,
    source.airflow_run_id, source.source
);
