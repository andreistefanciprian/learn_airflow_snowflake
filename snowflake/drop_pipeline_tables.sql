-- Clean migration for this local learning project.
--
-- WARNING: This permanently removes all weather pipeline data, including the
-- former LATEST_WEATHER snapshot. It preserves the database, schemas, role,
-- warehouse, service user, and PAT. Run setup.sql afterwards to recreate the
-- current table definitions and grants.
USE ROLE SYSADMIN;

-- Snowflake's DROP TABLE IF EXISTS still errors when the parent schema does
-- not exist. These guards make the script work for partially built demos.
CREATE DATABASE IF NOT EXISTS WEATHER_DB;
CREATE SCHEMA IF NOT EXISTS WEATHER_DB.RAW;
CREATE SCHEMA IF NOT EXISTS WEATHER_DB.CURATED;
CREATE SCHEMA IF NOT EXISTS WEATHER_DB.ANALYTICS;

DROP TABLE IF EXISTS WEATHER_DB.ANALYTICS.CITY_WEATHER_SUMMARY;
DROP TABLE IF EXISTS WEATHER_DB.CURATED.WEATHER_OBSERVATIONS;
DROP TABLE IF EXISTS WEATHER_DB.RAW.WEATHER_API_EVENTS;
DROP TABLE IF EXISTS WEATHER_DB.RAW.LATEST_WEATHER;
