# Airflow on kind — local learning setup

Local Airflow demo using Kind, KubernetesExecutor, Open-Meteo, and Snowflake.
Each Airflow task runs in its own Kubernetes pod.

## How the pipeline works

The `weather_pipeline` DAG runs hourly, at minute 1:

1. Read the city names from the `cities` DAG param.
2. Dynamic task mapping starts one `fetch_weather_event` task per city. Each
   task looks up the city's coordinates and timezone with the Open-Meteo
   geocoding API, then fetches one complete forecast response.
3. Merge each response into Snowflake raw storage without retry duplicates.
4. Validate the raw load for the current Airflow run.
5. Run `dbt build` to create the curated observations and daily summaries.
6. Run dbt's source and model data-quality tests.

The `cities` param defaults to Adelaide, Saarbrücken, Pașcani, and Lisbon.
The geocoder lookup takes the top result, so an ambiguous name such as
"Springfield" can resolve to the wrong city.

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

To fetch other cities, pass the `cities` param. The Graph view then shows one
mapped `fetch_weather_event` instance per city:

```bash
kubectl -n airflow exec deployment/airflow-scheduler -- \
  airflow dags trigger weather_pipeline --conf '{"cities": ["Tokyo", "Lima"]}'
```

## Tear down

Remove Airflow and the Kind cluster:

```bash
helmfile destroy
kind delete cluster --name data-platform
```

Run [`snowflake/cleanup.sql`](snowflake/cleanup.sql) in Snowflake to remove the
database, warehouse, role, and weather data. It keeps the service user.

## Automated PR review

On every push to a same-repo, non-draft pull request, a GitHub Actions job
checks out the PR head, runs the Kiro `pr-reviewer` agent, and posts the
findings as one GitHub pull request review (event `COMMENT`, never blocks a
merge). Fork PRs and draft PRs are skipped.

The first review covers the whole pull request. Each later push is reviewed
only for the commits added since the last review. If that commit is no longer
in the branch (for example after a force-push), the whole PR is reviewed again.
A push that adds no changes posts no review. Once a PR has a review, a push whose head commit was made by GitHub itself (Apply suggestion, a web edit, or Update branch) is also skipped; those commits are picked up when the next normal push triggers a review.

The review body contains a "Pull request overview" summary and a per-file
table. Each finding on a changed line of the full PR diff becomes an inline
comment; some include an Apply suggestion block. Findings that point outside
the PR diff appear in the summary instead.

The agent can read any file in the workspace and writes only `review.json`. It
has no shell access.

One-time setup:

1. Create a Kiro API key at [app.kiro.dev](https://app.kiro.dev) (API Keys
   section). A Pro, Pro+, Pro Max, or Power plan is required.
2. Add the key as a repository secret named `KIRO_API_KEY` under
   Settings > Secrets and variables > Actions.
