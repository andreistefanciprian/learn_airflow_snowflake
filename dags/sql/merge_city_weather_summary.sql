-- Grain: one row per city and local calendar date.
-- Forecast bounds are the latest values because a forecast can change.
MERGE INTO WEATHER_DB.ANALYTICS.CITY_WEATHER_SUMMARY AS target
USING (
    SELECT city, local_observation_date,
        MAX_BY(timezone, observed_at_utc) AS timezone,
        COUNT(*) AS observation_count,
        MIN(local_observed_at) AS first_observed_at,
        MAX(local_observed_at) AS last_observed_at,
        AVG(current_temperature_c) AS avg_current_temperature_c,
        MIN(current_temperature_c) AS min_current_temperature_c,
        MAX(current_temperature_c) AS max_current_temperature_c,
        MAX_BY(current_temperature_c, observed_at_utc) AS latest_temperature_c,
        MAX_BY(forecast_min_temperature_c, observed_at_utc) AS latest_forecast_min_c,
        MAX_BY(forecast_max_temperature_c, observed_at_utc) AS latest_forecast_max_c,
        AVG(wind_speed_kmh) AS avg_wind_speed_kmh,
        MAX(wind_speed_kmh) AS max_wind_speed_kmh,
        MAX_BY(wind_direction_degrees, observed_at_utc)
            AS latest_wind_direction_degrees,
        MAX(fetched_at) AS latest_fetched_at
    FROM WEATHER_DB.CURATED.WEATHER_OBSERVATIONS
    GROUP BY city, local_observation_date
) AS source
ON target.city = source.city
AND target.local_observation_date = source.local_observation_date
WHEN MATCHED THEN UPDATE SET
    timezone = source.timezone, observation_count = source.observation_count,
    first_observed_at = source.first_observed_at,
    last_observed_at = source.last_observed_at,
    avg_current_temperature_c = source.avg_current_temperature_c,
    min_current_temperature_c = source.min_current_temperature_c,
    max_current_temperature_c = source.max_current_temperature_c,
    latest_temperature_c = source.latest_temperature_c,
    latest_forecast_min_c = source.latest_forecast_min_c,
    latest_forecast_max_c = source.latest_forecast_max_c,
    avg_wind_speed_kmh = source.avg_wind_speed_kmh,
    max_wind_speed_kmh = source.max_wind_speed_kmh,
    latest_wind_direction_degrees = source.latest_wind_direction_degrees,
    latest_fetched_at = source.latest_fetched_at, updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (
    city, local_observation_date, timezone, observation_count,
    first_observed_at, last_observed_at, avg_current_temperature_c,
    min_current_temperature_c, max_current_temperature_c, latest_temperature_c,
    latest_forecast_min_c, latest_forecast_max_c, avg_wind_speed_kmh,
    max_wind_speed_kmh, latest_wind_direction_degrees, latest_fetched_at, updated_at
) VALUES (
    source.city, source.local_observation_date, source.timezone,
    source.observation_count, source.first_observed_at, source.last_observed_at,
    source.avg_current_temperature_c, source.min_current_temperature_c,
    source.max_current_temperature_c, source.latest_temperature_c,
    source.latest_forecast_min_c, source.latest_forecast_max_c,
    source.avg_wind_speed_kmh, source.max_wind_speed_kmh,
    source.latest_wind_direction_degrees, source.latest_fetched_at,
    CURRENT_TIMESTAMP()
);
