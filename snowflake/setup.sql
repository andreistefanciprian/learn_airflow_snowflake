-- Run this in a Snowflake worksheet as a user with SECURITYADMIN and
-- SYSADMIN privileges. Change AIRFLOW_USER to the Snowflake user that Airflow
-- will authenticate as. The script deliberately does not create or store a
-- password. This demo assumes cleanup.sql is used before rebuilding an older
-- or incompatible installation.

SET AIRFLOW_USER = 'AIRFLOW_SERVICE';
SET AIRFLOW_ROLE = 'AIRFLOW_WEATHER_ROLE';
SET AIRFLOW_WAREHOUSE = 'AIRFLOW_WEATHER_WH';

USE ROLE SECURITYADMIN;

CREATE ROLE IF NOT EXISTS IDENTIFIER($AIRFLOW_ROLE);
GRANT ROLE IDENTIFIER($AIRFLOW_ROLE) TO USER IDENTIFIER($AIRFLOW_USER);
-- Put the custom role below SYSADMIN in the standard role hierarchy so
-- SYSADMIN can manage the objects granted to it below.
GRANT ROLE IDENTIFIER($AIRFLOW_ROLE) TO ROLE SYSADMIN;

USE ROLE SYSADMIN;

CREATE WAREHOUSE IF NOT EXISTS IDENTIFIER($AIRFLOW_WAREHOUSE)
    WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE;

CREATE DATABASE IF NOT EXISTS WEATHER_DB;
CREATE SCHEMA IF NOT EXISTS WEATHER_DB.RAW;
CREATE SCHEMA IF NOT EXISTS WEATHER_DB.CURATED;
CREATE SCHEMA IF NOT EXISTS WEATHER_DB.ANALYTICS;

CREATE TABLE IF NOT EXISTS WEATHER_DB.RAW.WEATHER_API_EVENTS (
    raw_event_id VARCHAR NOT NULL,
    city VARCHAR NOT NULL,
    fetched_at TIMESTAMP_TZ NOT NULL,
    airflow_run_id VARCHAR NOT NULL,
    source VARCHAR NOT NULL,
    payload VARIANT NOT NULL,
    CONSTRAINT weather_api_events_pk PRIMARY KEY (raw_event_id) NOT ENFORCED
);

CREATE TABLE IF NOT EXISTS WEATHER_DB.CURATED.WEATHER_OBSERVATIONS (
    observation_id VARCHAR NOT NULL,
    city VARCHAR NOT NULL,
    local_observed_at TIMESTAMP_NTZ NOT NULL,
    observed_at_utc TIMESTAMP_NTZ NOT NULL,
    local_observation_date DATE NOT NULL,
    timezone VARCHAR NOT NULL,
    utc_offset_seconds INTEGER NOT NULL,
    current_temperature_c FLOAT NOT NULL,
    forecast_min_temperature_c FLOAT NOT NULL,
    forecast_max_temperature_c FLOAT NOT NULL,
    wind_speed_kmh FLOAT NOT NULL,
    wind_direction_degrees FLOAT NOT NULL,
    raw_event_id VARCHAR NOT NULL,
    fetched_at TIMESTAMP_TZ NOT NULL,
    airflow_run_id VARCHAR NOT NULL,
    source VARCHAR NOT NULL,
    CONSTRAINT weather_observations_pk PRIMARY KEY (observation_id) NOT ENFORCED
);

CREATE TABLE IF NOT EXISTS WEATHER_DB.ANALYTICS.CITY_WEATHER_SUMMARY (
    city VARCHAR NOT NULL,
    local_observation_date DATE NOT NULL,
    timezone VARCHAR NOT NULL,
    observation_count INTEGER NOT NULL,
    first_observed_at TIMESTAMP_NTZ NOT NULL,
    last_observed_at TIMESTAMP_NTZ NOT NULL,
    avg_current_temperature_c FLOAT NOT NULL,
    min_current_temperature_c FLOAT NOT NULL,
    max_current_temperature_c FLOAT NOT NULL,
    latest_temperature_c FLOAT NOT NULL,
    latest_forecast_min_c FLOAT NOT NULL,
    latest_forecast_max_c FLOAT NOT NULL,
    avg_wind_speed_kmh FLOAT NOT NULL,
    max_wind_speed_kmh FLOAT NOT NULL,
    latest_wind_direction_degrees FLOAT NOT NULL,
    latest_fetched_at TIMESTAMP_TZ NOT NULL,
    updated_at TIMESTAMP_TZ NOT NULL,
    CONSTRAINT city_weather_summary_pk
        PRIMARY KEY (city, local_observation_date) NOT ENFORCED
);

GRANT USAGE ON WAREHOUSE IDENTIFIER($AIRFLOW_WAREHOUSE)
    TO ROLE IDENTIFIER($AIRFLOW_ROLE);
GRANT USAGE ON DATABASE WEATHER_DB
    TO ROLE IDENTIFIER($AIRFLOW_ROLE);
GRANT USAGE ON SCHEMA WEATHER_DB.RAW
    TO ROLE IDENTIFIER($AIRFLOW_ROLE);
GRANT USAGE ON SCHEMA WEATHER_DB.CURATED
    TO ROLE IDENTIFIER($AIRFLOW_ROLE);
GRANT USAGE ON SCHEMA WEATHER_DB.ANALYTICS
    TO ROLE IDENTIFIER($AIRFLOW_ROLE);

-- dbt creates replacement relations while building models. During migration,
-- it uses a separate WEATHER_OBSERVATIONS_DBT table so the Airflow-maintained
-- production table remains untouched.
GRANT CREATE TABLE, CREATE VIEW ON SCHEMA WEATHER_DB.CURATED
    TO ROLE IDENTIFIER($AIRFLOW_ROLE);
GRANT CREATE TABLE, CREATE VIEW ON SCHEMA WEATHER_DB.ANALYTICS
    TO ROLE IDENTIFIER($AIRFLOW_ROLE);

-- Raw ingestion still uses DML only; it does not create Snowflake objects.
GRANT SELECT, INSERT, UPDATE ON TABLE WEATHER_DB.RAW.WEATHER_API_EVENTS
    TO ROLE IDENTIFIER($AIRFLOW_ROLE);
GRANT SELECT, INSERT, UPDATE ON TABLE WEATHER_DB.CURATED.WEATHER_OBSERVATIONS
    TO ROLE IDENTIFIER($AIRFLOW_ROLE);
GRANT SELECT, INSERT, UPDATE ON TABLE WEATHER_DB.ANALYTICS.CITY_WEATHER_SUMMARY
    TO ROLE IDENTIFIER($AIRFLOW_ROLE);

