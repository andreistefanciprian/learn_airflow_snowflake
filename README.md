# Airflow on kind — local learning setup

Local Airflow demo using Kind, KubernetesExecutor, Open-Meteo, and Snowflake.
Each Airflow task runs in its own Kubernetes pod.

## How the pipeline works

The `weather_pipeline` DAG runs daily at 06:00 UTC:

1. Fetch one complete Open-Meteo response for each city.
2. Merge each response into Snowflake raw storage without retry duplicates.
3. Convert the JSON into typed, validated weather observations.
4. Aggregate observations into one daily summary per city.
5. Validate row counts and logical-key uniqueness.

Airflow handles the API calls and raw loading. Snowflake SQL handles the two
transformations.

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

## Build

Run all shell commands from this directory.

1. Run [`snowflake/setup.sql`](snowflake/setup.sql) in Snowflake. It creates the
   database, tables, role, grants, and warehouse.
2. Create the local Kind cluster and Airflow namespace:

```bash
kind create cluster --config kind-config.yaml
kubectl create namespace airflow
kubectl apply -f dags-pvc.yaml
kubectl -n airflow create secret generic airflow-webserver-secret-key \
  --from-literal=webserver-secret-key="$(openssl rand -hex 32)"
```

3. Create the PAT-backed Snowflake connection Secret:

```bash
./scripts/configure-snowflake.sh
kubectl -n airflow get secret snowflake-conn -o name
```

See [docs/snowflake-secret.md](docs/snowflake-secret.md) for PAT setup and the
manual alternative. Never commit credentials or exported Secrets.

4. Deploy Airflow:

```bash
helmfile apply
kubectl -n airflow rollout status deployment/airflow-scheduler
```

The checked-in `logs/` directory provides the shared task-log mount. It must
exist before the Kind cluster is created.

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
