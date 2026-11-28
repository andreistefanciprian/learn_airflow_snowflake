"""
weather_pipeline
================
Fetches the latest weather conditions for four cities from Open-Meteo,
stores one current row per city in Snowflake, and validates the result.

Tasks
-----
1. extract_weather
   Calls the Open-Meteo API once per city and returns one current-weather
   row per city. The list is stored in XCom and passed to the next task.

2. load_to_snowflake
   Receives the row list via XCom. Creates the target table if it does
   not exist, then updates or inserts each city through one connection.
   The table therefore contains only the latest row for each city.

3. validate_data
   Confirms that the latest-weather table contains exactly one row per
   loaded city. Raises an error so Airflow marks the run as failed when
   the expected and actual counts differ.

Data flow
---------
extract_weather  -->  (XCom list of dicts)  -->  load_to_snowflake
                                                        |
                                               (XCom row count)
                                                        |
                                                 validate_data
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

import requests
from airflow.sdk import dag, task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

log = logging.getLogger(__name__)

# Each city carries its IANA timezone so Open-Meteo calculates the daily
# minimum and maximum for that city's local calendar day, rather than UTC.
CITIES = {
    "Adelaide":    {"lat": -34.9285, "lon":  138.6007, "tz": "Australia/Adelaide"},
    "Saarbrücken": {"lat":  49.2354, "lon":    7.0026, "tz": "Europe/Berlin"},
    "Pașcani":     {"lat":  47.2500, "lon":   26.7333, "tz": "Europe/Bucharest"},
    "Lisbon":      {"lat":  38.7169, "lon":   -9.1395, "tz": "Europe/Lisbon"},
}

SNOWFLAKE_CONN  = "snowflake_default"
SNOWFLAKE_TABLE = "WEATHER_DB.RAW.LATEST_WEATHER"


# This DAG runs daily at 06:00 UTC. Catchup is disabled because this is a
# current snapshot, not a historical pipeline. Limiting active runs to one
# prevents two runs from updating the same four city rows concurrently.
@dag(
    dag_id="weather_pipeline",
    schedule="0 6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "platform-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["weather", "snowflake"],
)
def weather_pipeline():

    @task()
    def extract_weather() -> list[dict]:
        """Return one current-weather snapshot for every configured city."""
        rows = []

        for city, cfg in CITIES.items():
            # One API call returns both the current observation and the local
            # day's forecast low/high. forecast_days=1 keeps the payload small.
            response = requests.get(
                "https://api.open-meteo.com/v1/forecast",
                params={
                    "latitude":      cfg["lat"],
                    "longitude":     cfg["lon"],
                    "current":       "temperature_2m,wind_speed_10m",
                    "daily":         "temperature_2m_min,temperature_2m_max",
                    "forecast_days": 1,
                    "timezone":      cfg["tz"],
                },
                timeout=10,
            )
            response.raise_for_status()
            payload = response.json()
            current = payload["current"]
            daily = payload["daily"]

            # Daily fields are arrays even when only one forecast day is
            # requested, hence the [0] access below.
            rows.append({
                "city":                  city,
                "observed_at":           current["time"],
                "forecast_date":         daily["time"][0],
                "current_temperature_c": current["temperature_2m"],
                "min_temperature_c":     daily["temperature_2m_min"][0],
                "max_temperature_c":     daily["temperature_2m_max"][0],
                "wind_speed_kmh":        current["wind_speed_10m"],
                "timezone":              cfg["tz"],
            })

            log.info("Fetched current weather for %s", city)

        log.info("Total rows extracted: %d", len(rows))
        # Airflow stores this small list in XCom and passes it to the load task.
        return rows

    @task()
    def load_to_snowflake(rows: list[dict]) -> int:
        """Upsert the latest snapshot while keeping one row per city."""
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN)

        # Matching only on city turns this into a snapshot table: an existing
        # city is refreshed, while a newly configured city is inserted.
        merge_sql = f"""
            MERGE INTO {SNOWFLAKE_TABLE} AS target
            USING (
                SELECT
                    %(city)s                  AS city,
                    %(observed_at)s           AS observed_at,
                    %(forecast_date)s         AS forecast_date,
                    %(current_temperature_c)s AS current_temperature_c,
                    %(min_temperature_c)s     AS min_temperature_c,
                    %(max_temperature_c)s     AS max_temperature_c,
                    %(wind_speed_kmh)s        AS wind_speed_kmh,
                    %(timezone)s              AS timezone
            ) AS source
            ON target.city = source.city
            WHEN MATCHED THEN UPDATE SET
                observed_at           = source.observed_at,
                forecast_date         = source.forecast_date,
                current_temperature_c = source.current_temperature_c,
                min_temperature_c     = source.min_temperature_c,
                max_temperature_c     = source.max_temperature_c,
                wind_speed_kmh        = source.wind_speed_kmh,
                timezone              = source.timezone
            WHEN NOT MATCHED THEN INSERT
                (city, observed_at, forecast_date, current_temperature_c,
                 min_temperature_c, max_temperature_c, wind_speed_kmh,
                 timezone)
            VALUES
                (source.city, source.observed_at, source.forecast_date,
                 source.current_temperature_c, source.min_temperature_c,
                 source.max_temperature_c, source.wind_speed_kmh,
                 source.timezone)
        """

        conn = hook.get_conn()
        try:
            cursor = conn.cursor()
            try:
                # The first run creates the table. The ALTER statements make
                # schema changes safe for an existing local learning database.
                cursor.execute(f"""
                    CREATE TABLE IF NOT EXISTS {SNOWFLAKE_TABLE} (
                        city                    VARCHAR,
                        observed_at             TIMESTAMP_NTZ,
                        forecast_date           DATE,
                        current_temperature_c   FLOAT,
                        min_temperature_c       FLOAT,
                        max_temperature_c       FLOAT,
                        wind_speed_kmh          FLOAT,
                        timezone                VARCHAR
                    )
                """)
                for column_name, column_type in (
                    ("observed_at", "TIMESTAMP_NTZ"),
                    ("forecast_date", "DATE"),
                    ("current_temperature_c", "FLOAT"),
                    ("min_temperature_c", "FLOAT"),
                    ("max_temperature_c", "FLOAT"),
                    ("timezone", "VARCHAR"),
                ):
                    cursor.execute(
                        f"ALTER TABLE {SNOWFLAKE_TABLE} "
                        f"ADD COLUMN IF NOT EXISTS {column_name} {column_type}"
                    )

                # executemany reuses this single Snowflake connection for all
                # cities instead of reconnecting once for every row.
                cursor.executemany(merge_sql, rows)
                conn.commit()
            finally:
                cursor.close()
        finally:
            conn.close()

        log.info("Merged %d rows into %s", len(rows), SNOWFLAKE_TABLE)
        return len(rows)

    @task()
    def validate_data(loaded_count: int) -> None:
        """Fail the DAG unless Snowflake contains one row per loaded city."""
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN)

        rows = hook.get_records(f"""
            SELECT city, COUNT(*) AS cnt
            FROM {SNOWFLAKE_TABLE}
            GROUP BY city
            ORDER BY city
        """)

        log.info("Latest-weather validation results:")
        total_found = 0
        for city, cnt in rows:
            log.info("  %-16s %d rows", city, cnt)
            total_found += cnt

        if total_found != loaded_count:
            # Raising an exception is how a TaskFlow task tells Airflow that
            # data quality failed; retries and UI status then work normally.
            raise ValueError(
                f"Validation failed: loaded {loaded_count} rows "
                f"but found {total_found} in Snowflake"
            )

        log.info("Validation passed — %d rows confirmed in Snowflake", total_found)

    # Calling decorated functions defines task dependencies; Airflow executes
    # the resulting graph later, rather than running these functions now.
    rows = extract_weather()
    loaded_count = load_to_snowflake(rows)
    validate_data(loaded_count)


# Instantiate the DAG so Airflow discovers it while parsing this module.
weather_pipeline()
