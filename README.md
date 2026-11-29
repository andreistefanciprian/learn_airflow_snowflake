# Airflow on kind — local learning setup

This mirrors the HP Astronomer/EKS shape locally. It uses
`KubernetesExecutor`, so every task runs in its own pod.

## Weather data model

| Table | Grain and logical key | Purpose |
| --- | --- | --- |
| `RAW.WEATHER_API_EVENTS` | One response per Airflow run, city, and source; deterministic `raw_event_id` | Complete Open-Meteo response as `VARIANT`, with ingestion metadata |
| `CURATED.WEATHER_OBSERVATIONS` | One city/local observation time/UTC offset; deterministic `observation_id` | Validated temperatures, forecast bounds, wind, local and UTC time, and lineage |
| `ANALYTICS.CITY_WEATHER_SUMMARY` | One city and local calendar date | Counts, observation range, temperature aggregates/latest value, latest forecast, and wind metrics |

Airflow calls Open-Meteo and idempotently loads raw events. Checked-in
Snowflake SQL performs curated extraction/deduplication and daily aggregation.
There are no scheduled Snowflake tasks: the auto-suspending `XSMALL` warehouse
runs only while the daily Airflow DAG is active.

`RAW.LATEST_WEATHER` is retired because it discarded history and duplicated a
simple query over curated data. The current row per city is:

```sql
SELECT *
FROM WEATHER_DB.CURATED.WEATHER_OBSERVATIONS
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY city ORDER BY local_observed_at DESC, fetched_at DESC
) = 1;
```

## Prerequisites

- kind, kubectl, helm, and helmfile
- Docker
- a Snowflake service user and PAT

## Build

Run all shell commands from this directory.

1. In a Snowflake worksheet, run [`snowflake/setup.sql`](snowflake/setup.sql)
   with `SECURITYADMIN` and `SYSADMIN` access. It creates the database, three
   tables, role, grants, and auto-suspending `XSMALL` warehouse.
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

See [docs/snowflake-secret.md](docs/snowflake-secret.md) for the PAT details and
manual alternative. Never commit a PAT, completed connection JSON, exported
Kubernetes Secret, or connection URI.

4. Deploy Airflow:

```bash
helmfile apply
kubectl -n airflow rollout status deployment/airflow-scheduler
```

The checked-in `logs/` directory must exist before creating the Kind cluster;
it supplies the shared log mount used by Airflow task pods.

## Run

Verify Airflow, trigger the pipeline, and watch the run:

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

Then run [`snowflake/cleanup.sql`](snowflake/cleanup.sql) in Snowflake to remove
the demo database, warehouse, role, and all weather data. The service user is
left in place because it may be shared with another learning project.
