# Airflow on kind — local learning setup

Local Airflow demo using Kind, KubernetesExecutor, Open-Meteo, and Snowflake.
Each Airflow task runs in its own Kubernetes pod.

## How the pipeline works

The `weather_pipeline` DAG runs daily at 06:00 UTC:

1. Fetch one complete Open-Meteo response for each city.
2. Merge each response into Snowflake raw storage without retry duplicates.
3. Validate the raw load for the current Airflow run.
4. Run `dbt build` to create the curated observations and daily summaries.
5. Run dbt's source and model data-quality tests.

Airflow handles orchestration, API calls, and raw loading. dbt owns the
Snowflake transformations, dependency graph, and data-quality tests.

## Tables

| Table | Grain and logical key | Purpose |
| --- | --- | --- |
| `RAW.WEATHER_API_EVENTS` | Airflow run + city + source | Complete API response as `VARIANT` plus ingestion metadata |
| `CURATED.WEATHER_OBSERVATIONS` | City + local time + UTC offset | Typed observation, forecast, wind, and lineage fields |
| `ANALYTICS.CITY_WEATHER_SUMMARY` | City + local date | Daily observation metrics and latest forecast values |

Raw retries deduplicate by `raw_event_id`. Curated observations deduplicate by
`observation_id`. The `XSMALL` warehouse auto-suspends after 60 seconds.

## Prerequisites

- kind, kubectl, helm, and helmfile
- Docker
- Snowflake service user and PAT
- Python 3.11 for optional local dbt development

## Build

Run all shell commands from this directory.

1. Run [`snowflake/setup.sql`](snowflake/setup.sql) in Snowflake. It creates the
   database, tables, role, grants, and warehouse.
2. Build the Airflow image containing dbt and this dbt project:

```bash
docker build -t bhp-airflow:3.2.2-dbt .
```

3. Create the local Kind cluster, load the image, and create the Airflow
   namespace:

```bash
kind create cluster --config kind-config.yaml
kind load docker-image bhp-airflow:3.2.2-dbt --name data-platform
kubectl create namespace airflow
kubectl apply -f dags-pvc.yaml
kubectl -n airflow create secret generic airflow-webserver-secret-key \
  --from-literal=webserver-secret-key="$(openssl rand -hex 32)"
```

4. Create the PAT-backed Snowflake connection Secret:

```bash
./scripts/configure-snowflake.sh
kubectl -n airflow get secret snowflake-conn -o name
```

See [docs/snowflake-secret.md](docs/snowflake-secret.md) for PAT setup and the
manual alternative. Never commit credentials or exported Secrets.

5. Deploy Airflow:

```bash
helmfile apply
kubectl -n airflow rollout status deployment/airflow-scheduler
```

The checked-in `logs/` directory provides the shared task-log mount. It must
exist before the Kind cluster is created.

## Local dbt development

Airflow runs dbt automatically in the deployed pipeline. To develop or test
models directly from this directory:

```bash
/usr/local/bin/python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dbt.txt
cp .env.example .env
cp dbt/profiles.yml.example dbt/profiles.yml
```

Add the Snowflake connection values to `.env`, then run:

```bash
set -a
source .env
set +a
dbt build --select +city_weather_summary \
  --project-dir dbt \
  --profiles-dir dbt
```

## Run

Test the connection, trigger the DAG, and watch the task pods:

```bash
kubectl -n airflow exec deployment/airflow-scheduler -- \
  airflow connections test snowflake_default
kubectl -n airflow exec deployment/airflow-scheduler -- \
  airflow dags list-import-errors
kubectl -n airflow exec deployment/airflow-scheduler -- \
  airflow dags trigger weather_pipeline
kubectl get pods -n airflow -w
```

To use the UI:

```bash
kubectl port-forward svc/airflow-api-server 8080:8080 -n airflow
```

Open http://localhost:8080 and sign in with `admin` / `admin`.

## Tear down

Remove Airflow and the Kind cluster:

```bash
helmfile destroy
kind delete cluster --name data-platform
```

Run [`snowflake/cleanup.sql`](snowflake/cleanup.sql) in Snowflake to remove the
database, warehouse, role, and weather data. It keeps the service user.
