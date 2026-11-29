-- Data-only reset for the current weather pipeline; preserves users, PATs,
-- roles, warehouse, database, schemas, and table definitions. For migrations
-- or schema changes, use drop_pipeline_tables.sql followed by setup.sql.
USE ROLE SYSADMIN;

TRUNCATE TABLE IF EXISTS WEATHER_DB.ANALYTICS.CITY_WEATHER_SUMMARY;
TRUNCATE TABLE IF EXISTS WEATHER_DB.CURATED.WEATHER_OBSERVATIONS;
TRUNCATE TABLE IF EXISTS WEATHER_DB.RAW.WEATHER_API_EVENTS;

-- The former snapshot is intentionally retired by the three-stage model.
DROP TABLE IF EXISTS WEATHER_DB.RAW.LATEST_WEATHER;
