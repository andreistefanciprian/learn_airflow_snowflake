"""Load Open-Meteo data into three Snowflake stages.

Tasks:
1. Fetch one complete API response per city.
2. Idempotently merge the responses into RAW.WEATHER_API_EVENTS.
3. Build typed, deduplicated CURATED.WEATHER_OBSERVATIONS with Snowflake SQL.
4. Build daily ANALYTICS.CITY_WEATHER_SUMMARY rows with Snowflake SQL.
5. Validate this run and the downstream table grains.
"""

from __future__ import annotations

import hashlib
import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.sdk import dag, get_current_context, task

log = logging.getLogger(__name__)
CITIES = {
    "Adelaide": {"lat": -34.9285, "lon": 138.6007, "tz": "Australia/Adelaide"},
    "Saarbrücken": {"lat": 49.2354, "lon": 7.0026, "tz": "Europe/Berlin"},
    "Pașcani": {"lat": 47.2500, "lon": 26.7333, "tz": "Europe/Bucharest"},
    "Lisbon": {"lat": 38.7169, "lon": -9.1395, "tz": "Europe/Lisbon"},
}
SNOWFLAKE_CONN = "snowflake_default"
RAW_TABLE = "WEATHER_DB.RAW.WEATHER_API_EVENTS"
SQL_DIR = Path(__file__).with_name("sql")
SOURCE = "open-meteo"


def _run_sql_file(filename: str) -> None:
    """Execute a checked-in Snowflake transformation as one transaction."""
    sql = (SQL_DIR / filename).read_text(encoding="utf-8")
    SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN).run(
        sql, autocommit=False, split_statements=True
    )


@dag(
    dag_id="weather_pipeline",
    schedule="0 6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "platform-engineering", "retries": 2,
                  "retry_delay": timedelta(minutes=5)},
    tags=["weather", "snowflake"],
)
def weather_pipeline():
    """Fetch complete responses, then let Snowflake shape and aggregate them."""

    @task()
    def fetch_weather_events() -> list[dict]:
        """Call Open-Meteo once per city and retain each complete response."""
        run_id = get_current_context()["run_id"]
        events = []
        for city, cfg in CITIES.items():
            response = requests.get(
                "https://api.open-meteo.com/v1/forecast",
                params={
                    "latitude": cfg["lat"], "longitude": cfg["lon"],
                    "current": "temperature_2m,wind_speed_10m,wind_direction_10m",
                    "daily": "temperature_2m_min,temperature_2m_max",
                    "forecast_days": 1,
                    # Local timestamps and daily forecasts must share the
                    # city's calendar, including daylight-saving transitions.
                    "timezone": cfg["tz"],
                },
                timeout=20,
            )
            response.raise_for_status()
            fetched_at = datetime.now(timezone.utc).isoformat()
            raw_event_id = hashlib.sha256(
                f"{run_id}|{city}|{SOURCE}".encode("utf-8")
            ).hexdigest()
            events.append({
                "raw_event_id": raw_event_id, "city": city,
                "fetched_at": fetched_at, "airflow_run_id": run_id,
                "source": SOURCE,
                "payload_json": json.dumps(response.json(), ensure_ascii=False,
                                           separators=(",", ":")),
            })
            # Metadata only: payloads and credentials do not belong in logs.
            log.info("Fetched weather event for %s at %s", city, fetched_at)
        return events

    @task()
    def load_raw_events(events: list[dict]) -> int:
        """Merge raw events by run/city/source so retries cannot duplicate them."""
        merge_sql = f"""
            MERGE INTO {RAW_TABLE} AS target
            USING (SELECT %(raw_event_id)s AS raw_event_id, %(city)s AS city,
                    TO_TIMESTAMP_TZ(%(fetched_at)s) AS fetched_at,
                    %(airflow_run_id)s AS airflow_run_id, %(source)s AS source,
                    PARSE_JSON(%(payload_json)s) AS payload) AS source
            ON target.raw_event_id = source.raw_event_id
            WHEN MATCHED THEN UPDATE SET fetched_at = source.fetched_at,
                payload = source.payload
            WHEN NOT MATCHED THEN INSERT
                (raw_event_id, city, fetched_at, airflow_run_id, source, payload)
            VALUES (source.raw_event_id, source.city, source.fetched_at,
                    source.airflow_run_id, source.source, source.payload)
        """
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN)
        conn = hook.get_conn()
        try:
            cursor = conn.cursor()
            try:
                cursor.executemany(merge_sql, events)
                conn.commit()
            finally:
                cursor.close()
        finally:
            conn.close()
        log.info("Merged %d raw events into %s", len(events), RAW_TABLE)
        return len(events)

    @task()
    def build_curated_observations(_: int) -> None:
        """Run typed extraction, validation, and stable-key deduplication."""
        _run_sql_file("merge_curated_weather_observations.sql")

    @task()
    def build_city_daily_summaries() -> None:
        """Refresh daily per-city metrics from curated observations."""
        _run_sql_file("merge_city_weather_summary.sql")

    @task()
    def validate_data(expected_raw_events: int) -> None:
        """Check this run's raw rows and the downstream logical-key grains."""
        run_id = get_current_context()["run_id"]
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN)
        raw_count = hook.get_first(
            f"SELECT COUNT(*) FROM {RAW_TABLE} WHERE airflow_run_id = %s",
            parameters=(run_id,),
        )[0]
        curated_count = hook.get_first("""
            SELECT COUNT(*) FROM WEATHER_DB.CURATED.WEATHER_OBSERVATIONS
            WHERE airflow_run_id = %s
        """, parameters=(run_id,))[0]
        summarized_count = hook.get_first("""
            SELECT COUNT(*)
            FROM WEATHER_DB.ANALYTICS.CITY_WEATHER_SUMMARY AS summary
            WHERE (summary.city, summary.local_observation_date) IN (
                SELECT city, local_observation_date
                FROM WEATHER_DB.CURATED.WEATHER_OBSERVATIONS
                WHERE airflow_run_id = %s
            )
        """, parameters=(run_id,))[0]
        duplicate_observations = hook.get_first("""
            SELECT COUNT(*) FROM (
                SELECT observation_id FROM WEATHER_DB.CURATED.WEATHER_OBSERVATIONS
                GROUP BY observation_id HAVING COUNT(*) > 1)
        """)[0]
        duplicate_summaries = hook.get_first("""
            SELECT COUNT(*) FROM (
                SELECT city, local_observation_date
                FROM WEATHER_DB.ANALYTICS.CITY_WEATHER_SUMMARY
                GROUP BY city, local_observation_date HAVING COUNT(*) > 1)
        """)[0]
        if raw_count != expected_raw_events:
            raise ValueError(
                f"Expected {expected_raw_events} raw events for this run; found {raw_count}"
            )
        if curated_count != expected_raw_events or summarized_count != expected_raw_events:
            raise ValueError(
                f"Expected {expected_raw_events} curated and summarized city rows; "
                f"found {curated_count} curated and {summarized_count} summarized"
            )
        if duplicate_observations or duplicate_summaries:
            raise ValueError(
                "Logical-key validation failed: "
                f"{duplicate_observations} duplicate observations and "
                f"{duplicate_summaries} duplicate summaries"
            )
        log.info(
            "Validated %d rows through raw, curated, and daily summary grains",
            raw_count,
        )

    # Airflow owns API I/O and raw loading. Snowflake SQL owns both downstream
    # transformations; validation waits for the daily merge to succeed.
    raw_count = load_raw_events(fetch_weather_events())
    curated = build_curated_observations(raw_count)
    summary = build_city_daily_summaries()
    curated >> summary >> validate_data(raw_count)


weather_pipeline()
