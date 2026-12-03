"""Load Open-Meteo data into Snowflake and build tested dbt models.

The cities come from the `cities` DAG param (a list of names). Scheduled runs
use the default list. For a manual run, trigger with a different list, e.g.
`airflow dags trigger weather_pipeline --conf '{"cities": ["Tokyo", "Lima"]}'`.

Tasks:
1. List the cities for this run.
2. Dynamic task mapping: one `fetch_weather_event` task instance per city. Each
   looks up the city's coordinates and timezone with the Open-Meteo geocoding
   API, then fetches one complete forecast response.
3. Idempotently merge the responses into RAW.WEATHER_API_EVENTS.
4. Validate that this run's raw events were loaded.
5. Build and test the curated and analytics models with dbt.

The geocoder lookup takes the top result only, so an ambiguous name such as
"Springfield" can resolve to the wrong city. Use a name that is unique enough.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import subprocess
from datetime import datetime, timedelta, timezone

import pendulum
import requests
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.sdk import Param, dag, get_current_context, task

log = logging.getLogger(__name__)

DEFAULT_CITIES = ["Adelaide", "Saarbrücken", "Pașcani", "Lisbon"]
GEOCODING_URL = "https://geocoding-api.open-meteo.com/v1/search"
SNOWFLAKE_CONN = "snowflake_default"
RAW_TABLE = "WEATHER_DB.RAW.WEATHER_API_EVENTS"
DBT_PROJECT_DIR = "/opt/airflow/dbt"
DBT_PROFILES_DIR = f"{DBT_PROJECT_DIR}/runtime"
SOURCE = "open-meteo"


def _dbt_environment() -> dict[str, str]:
    """Map the Airflow Snowflake connection to dbt without logging secrets."""
    connection = SnowflakeHook(
        snowflake_conn_id=SNOWFLAKE_CONN
    ).get_connection(SNOWFLAKE_CONN)
    extra = connection.extra_dejson
    environment = os.environ.copy()
    environment.update({
        "DBT_SNOWFLAKE_ACCOUNT": extra["account"],
        "DBT_SNOWFLAKE_USER": connection.login,
        "DBT_SNOWFLAKE_PAT": connection.password,
        "DBT_SNOWFLAKE_ROLE": extra["role"],
        "DBT_SNOWFLAKE_DATABASE": extra["database"],
        "DBT_SNOWFLAKE_WAREHOUSE": extra["warehouse"],
        "DBT_SNOWFLAKE_SCHEMA": connection.schema or "RAW",
    })
    log.info("Running dbt with environment %s", environment)
    return environment


@dag(
    dag_id="weather_pipeline",
    schedule="1 * * * *",
    start_date=pendulum.datetime(2024, 1, 1, tz="Australia/Adelaide"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "platform-engineering", "retries": 2,
                  "retry_delay": timedelta(minutes=5)},
    params={
        "cities": Param(
            DEFAULT_CITIES,
            type="array",
            items={"type": "string", "minLength": 1},
            minItems=1,
            description="City names to fetch. Coordinates and timezone are "
                        "looked up from the Open-Meteo geocoding API (top "
                        "result), so ambiguous names may resolve to the "
                        "wrong city.",
        ),
    },
    tags=["weather", "snowflake"],
)
def weather_pipeline():
    """Fetch one response per city, then let Snowflake shape and aggregate them."""

    @task()
    def list_cities() -> list[str]:
        """Return the unique, non-empty city names from the `cities` param."""
        names = get_current_context()["params"]["cities"]
        cities = list(dict.fromkeys(name.strip() for name in names if name.strip()))
        log.info("Fetching weather for %d cities", len(cities))
        return cities

    @task()
    def fetch_weather_event(city: str) -> dict:
        """Geocode one city, then fetch and retain its complete forecast response."""
        run_id = get_current_context()["run_id"]
        geocode = requests.get(
            GEOCODING_URL,
            params={"name": city, "count": 1, "language": "en", "format": "json"},
            timeout=20,
        )
        geocode.raise_for_status()
        results = geocode.json().get("results")
        if not results:
            raise ValueError(f"Open-Meteo geocoding found no match for {city!r}")
        place = results[0]  # Top result only: ambiguous names may be wrong.
        log.info("Resolved %r to %s, %s (%s)", city, place["name"],
                 place.get("country"), place["timezone"])

        response = requests.get(
            "https://api.open-meteo.com/v1/forecast",
            params={
                "latitude": place["latitude"], "longitude": place["longitude"],
                "current": "temperature_2m,wind_speed_10m,wind_direction_10m",
                "daily": "temperature_2m_min,temperature_2m_max",
                "forecast_days": 1,
                # Local timestamps and daily forecasts must share the
                # city's calendar, including daylight-saving transitions.
                "timezone": place["timezone"],
            },
            timeout=20,
        )
        response.raise_for_status()
        fetched_at = datetime.now(timezone.utc).isoformat()
        # The supplied name (not the geocoded spelling) is the stable city key.
        raw_event_id = hashlib.sha256(
            f"{run_id}|{city}|{SOURCE}|{fetched_at}".encode("utf-8")
        ).hexdigest()
        # Metadata only: payloads and credentials do not belong in logs.
        log.info("Fetched weather event for %s at %s", city, fetched_at)
        return {
            "raw_event_id": raw_event_id, "city": city,
            "fetched_at": fetched_at, "airflow_run_id": run_id,
            "source": SOURCE,
            "payload_json": json.dumps(response.json(), ensure_ascii=False,
                                       separators=(",", ":")),
        }

    @task()
    def load_raw_events(events: list[dict]) -> int:
        """Merge raw events by run/city/source so retries cannot duplicate them."""
        events = list(events)  # Mapped results arrive as a lazy sequence.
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
    def validate_raw_load(expected_raw_events: int) -> int:
        """Check that this run loaded the expected number of raw events."""
        run_id = get_current_context()["run_id"]
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN)
        raw_count = hook.get_first(
            f"SELECT COUNT(*) FROM {RAW_TABLE} WHERE airflow_run_id = %s",
            parameters=(run_id,),
        )[0]
        if raw_count != expected_raw_events:
            raise ValueError(
                f"Expected {expected_raw_events} raw events for this run; found {raw_count}"
            )
        log.info("Validated %d raw events for this run", raw_count)
        return raw_count

    @task()
    def build_and_test_dbt_models(_: int) -> None:
        """Build the model graph and let dbt enforce its data tests."""
        subprocess.run(
            [
                "dbt", "build",
                "--project-dir", DBT_PROJECT_DIR,
                "--profiles-dir", DBT_PROFILES_DIR,
                "--select", "+city_weather_summary",
            ],
            check=True,
            env=_dbt_environment(),
        )

    # Airflow owns API I/O and raw loading; dbt owns transformations and tests.
    events = fetch_weather_event.expand(city=list_cities())
    raw_count = load_raw_events(events)
    validated_count = validate_raw_load(raw_count)
    build_and_test_dbt_models(validated_count)


weather_pipeline()
