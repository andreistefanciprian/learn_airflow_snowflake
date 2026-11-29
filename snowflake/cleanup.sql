-- Remove the Snowflake resources created by setup.sql.
--
-- WARNING: This permanently drops all raw, curated, and analytics weather
-- data by dropping WEATHER_DB.
-- Run this only when WEATHER_DB, AIRFLOW_WEATHER_WH, and AIRFLOW_WEATHER_ROLE
-- are dedicated to this local learning setup.
--
-- Run as a user with SYSADMIN and SECURITYADMIN privileges. This script does
-- not drop AIRFLOW_SERVICE because setup.sql may have used a pre-existing user.

SET AIRFLOW_ROLE = 'AIRFLOW_WEATHER_ROLE';
SET AIRFLOW_WAREHOUSE = 'AIRFLOW_WEATHER_WH';

USE ROLE SYSADMIN;

DROP DATABASE IF EXISTS WEATHER_DB;
DROP WAREHOUSE IF EXISTS IDENTIFIER($AIRFLOW_WAREHOUSE);

USE ROLE SECURITYADMIN;

-- Dropping the role also removes its grants to users and to SYSADMIN.
DROP ROLE IF EXISTS IDENTIFIER($AIRFLOW_ROLE);
