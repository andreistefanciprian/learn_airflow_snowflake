# Weather dbt project

This project will own transformations after Airflow loads
`WEATHER_DB.RAW.WEATHER_API_EVENTS`.

For now, it contains only the project configuration and the raw source. The
existing Airflow DAG and transformation SQL are intentionally unchanged.

## First local setup

Run these commands from the `airflow/` directory:

```bash
/usr/local/bin/python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dbt.txt
cp .env.example .env
cp dbt/profiles.yml.example dbt/profiles.yml
```

Edit `.env` with the Snowflake account identifier and programmatic access
token already used by this project. Then export the values and check the
connection:

```bash
set -a
source .env
set +a
dbt debug --project-dir dbt --profiles-dir dbt
```

The real `.env` and `profiles.yml` files are deliberately not committed.
`dbt debug` only checks configuration and connectivity; it does not build or
replace Snowflake tables.

## Curated migration model

The first model builds as `CURATED.WEATHER_OBSERVATIONS_DBT`, leaving the
Airflow-maintained `CURATED.WEATHER_OBSERVATIONS` table unchanged. Before the
first build, a Snowflake administrator must apply the `CREATE TABLE` and
`CREATE VIEW` grants in `snowflake/setup.sql`.

Build the model, run its data tests, and compare it with the legacy table:

```bash
dbt build --select weather_observations \
  --project-dir dbt \
  --profiles-dir dbt
```

The analytics model depends on the curated model through `ref()`. Build both
models in dependency order, run their tests, and compare both with the legacy
tables using:

```bash
dbt build --select +city_weather_summary \
  --project-dir dbt \
  --profiles-dir dbt
```
