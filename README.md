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

## First-time local cluster setup

Run from `airflow/`. Recreate older clusters so Kind receives the DAG and log
mounts in `kind-config.yaml`. The checked-in empty `logs/` directory must exist
before `kind create cluster`; creating it afterwards cannot repair an existing
Docker bind mount.

```bash
kind delete cluster --name data-platform
kind create cluster --config kind-config.yaml
docker exec data-platform-worker ls -l /dags
docker exec data-platform-worker2 ls -l /dags
docker exec data-platform-worker ls -ld /logs
docker exec data-platform-worker2 ls -ld /logs

kubectl create namespace airflow
kubectl apply -f dags-pvc.yaml
kubectl -n airflow create secret generic airflow-webserver-secret-key \
  --from-literal=webserver-secret-key="$(openssl rand -hex 32)"
```

## Snowflake setup and migration

Run [`snowflake/setup.sql`](snowflake/setup.sql) in a worksheet with
`SECURITYADMIN` and `SYSADMIN` access. It is idempotent and creates the three
schemas/tables, least-privilege grants, and `XSMALL` warehouse. It does not
alter the service user or its PAT.

Create the `snowflake-conn` Kubernetes Secret using the existing PAT workflow
in [docs/snowflake-secret.md](docs/snowflake-secret.md). The preferred wizard
keeps the PAT in memory:

```bash
./scripts/configure-snowflake.sh
```

Because this is a local learning environment and the previous weather data is
disposable, the recommended migration is a clean table rebuild. This prevents
`CREATE TABLE IF NOT EXISTS` from silently retaining an older column layout:

1. Run [`snowflake/drop_pipeline_tables.sql`](snowflake/drop_pipeline_tables.sql).
2. Run [`snowflake/setup.sql`](snowflake/setup.sql) to recreate all three tables
   and grants.
3. Deploy the updated DAG and trigger it once.
4. Verify raw, curated, and analytics rows.

The drop script removes `LATEST_WEATHER` and any earlier versions of the three
stage tables. It preserves the database, schemas, role, warehouse, service
user, and PAT integration. It also tolerates a partially built setup where the
curated or analytics schema does not exist yet.

For a data-only reset when the current schemas are already correct, run
[`snowflake/reset_pipeline.sql`](snowflake/reset_pipeline.sql). It truncates the
three tables while preserving their definitions and all Snowflake identity and
authentication objects. The next DAG run repopulates all stages.

Never commit a completed connection JSON, exported Secret, PAT, or Kubernetes
Secret value. `.gitignore` excludes `snowflake-conn.json`, exported
`snowflake-conn-secret*.yaml`, `.env*`, private keys, and rendered manifests.

## Deploy and verify

Do not deploy until the Snowflake Secret exists.

```bash
kubectl -n airflow get secret snowflake-conn -o name
helmfile diff
helmfile apply

kubectl -n airflow rollout status deployment/airflow-scheduler
kubectl -n airflow exec deployment/airflow-scheduler -- \
  airflow connections test snowflake_default
kubectl -n airflow exec deployment/airflow-scheduler -- \
  airflow dags list-import-errors
kubectl -n airflow exec deployment/airflow-scheduler -- \
  airflow dags trigger weather_pipeline
```

If the Secret changes, restart its consumers because environment variables in
running pods do not update:

```bash
kubectl -n airflow rollout restart deployment/airflow-scheduler
kubectl -n airflow rollout restart deployment/airflow-api-server
kubectl -n airflow rollout restart deployment/airflow-dag-processor
kubectl -n airflow rollout restart statefulset/airflow-triggerer
```

Watch pods and open the UI:

```bash
kubectl get pods -n airflow -w
kubectl port-forward svc/airflow-api-server 8080:8080 -n airflow
```

Open http://localhost:8080 (local default: `admin` / `admin`). The Airflow image
must contain `apache-airflow-providers-snowflake`; use a custom image outside
this local learning environment rather than installing packages at pod start.

## Teardown

```bash
helmfile destroy
kind delete cluster --name data-platform
```

To permanently remove the dedicated Snowflake database, warehouse, role, and
all pipeline data, run [`snowflake/cleanup.sql`](snowflake/cleanup.sql). It does
not drop `AIRFLOW_SERVICE`, which may predate this project.
