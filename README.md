# Airflow on kind — local learning setup

Mirrors the HP Astronomer/EKS stack locally.  
**Executor**: KubernetesExecutor — every task runs as its own pod, same as prod.

## Prerequisites

- kind, kubectl, helm, helmfile installed (all confirmed ✓)
- Docker running

## First-time setup

> The kind cluster needs to be recreated with the extraMounts that expose
> the local `dags/` folder inside the worker nodes. If your cluster is
> already running from the old config, delete and recreate it.

```bash
cd airflow/
kind delete cluster --name data-platform
kind create cluster --config kind-config.yaml

# Verify the local DAG source is visible inside both Kind workers
docker exec data-platform-worker ls -l /dags
docker exec data-platform-worker2 ls -l /dags

# Both workers must also see the shared task-log directory
docker exec data-platform-worker ls -ld /logs
docker exec data-platform-worker2 ls -ld /logs

# Prepare the namespace and DAG storage before creating any Secrets
kubectl create namespace airflow
kubectl apply -f dags-pvc.yaml

# Create a random webserver session-signing key without saving it to a file
kubectl -n airflow create secret generic airflow-webserver-secret-key \
  --from-literal=webserver-secret-key="$(openssl rand -hex 32)"
```

## Configure Snowflake for the weather DAG

The weather DAG writes one current row per city to
`WEATHER_DB.RAW.LATEST_WEATHER` using the Airflow connection
`snowflake_default`. Each run updates those four rows rather than storing a
full hourly forecast history. Each row contains the city's current temperature
and wind speed plus the forecast minimum and maximum for that city's local
calendar day.

1. Create a Snowflake service user named `AIRFLOW_SERVICE`, or choose an
   existing service user. Programmatic access tokens (PATs) for service users
   must satisfy your Snowflake network and authentication policies.
2. Open a Snowflake SQL worksheet, update `AIRFLOW_USER` if necessary, and run
   [`snowflake/setup.sql`](snowflake/setup.sql). It creates the database,
   schema, least-privilege role, and an auto-suspending `XSMALL` warehouse.
   The DAG creates the table itself on its first run.
3. Find the account identifier with:

   ```sql
   SELECT CURRENT_ORGANIZATION_NAME() || '-' || CURRENT_ACCOUNT_NAME();
   ```

   Keep the hyphen in the returned `ORG-ACCOUNT` value. Do not replace it with
   a dot; `ORG.ACCOUNT` produces an invalid Snowflake hostname for this
   connector configuration.

4. As `SECURITYADMIN`, create a PAT for the same `AIRFLOW_SERVICE` login and
   restrict it to the role granted by `setup.sql`:

   ```sql
   USE ROLE SECURITYADMIN;

   ALTER USER AIRFLOW_SERVICE
     ADD PROGRAMMATIC ACCESS TOKEN AIRFLOW_LOCAL
     ROLE_RESTRICTION = 'AIRFLOW_WEATHER_ROLE'
     DAYS_TO_EXPIRY = 15;
   ```

   Copy `token_secret` from the result immediately; Snowflake displays it only
   once. To inspect token status later without revealing its secret, run:

   ```sql
   SHOW USER PROGRAMMATIC ACCESS TOKENS FOR USER AIRFLOW_SERVICE;
   ```

5. Run the interactive setup wizard from this directory. It asks for the
   public account identifier and reads the PAT with hidden input, applies the
   `snowflake-conn` Secret without putting the PAT in shell history, command
   arguments, or local files, and restarts existing Airflow workloads so they
   read the new value. The connection intentionally supplies the PAT through
   Airflow's password field without setting `authenticator`; this matches
   Snowflake's supported PAT-as-password mode and the Airflow provider's
   connection mapping:

   ```bash
   ./scripts/configure-snowflake.sh
   ```

   For subsequent local cluster recreations, if you already exported the
   working Secret to `snowflake-conn-secret.yaml`, restore it directly instead
   of generating another PAT:

   ```bash
   chmod 600 snowflake-conn-secret.yaml
   kubectl apply -f snowflake-conn-secret.yaml
   ```

   The file contains the live PAT. It is ignored by Git and must not be shared
   or committed; Kubernetes Secret `data` is base64-encoded, not encrypted.

6. Confirm the Secret exists before deploying Airflow. This command shows only
   its name and does not expose the connection credential:

   ```bash
   kubectl -n airflow get secret snowflake-conn -o name
   ```

   Optionally decode and inspect the connection JSON without displaying its
   password (requires `jq`):

   ```bash
   kubectl -n airflow get secret snowflake-conn \
     -o jsonpath='{.data.connection_uri}' | \
     base64 --decode | \
     jq 'del(.password)'
   ```

## Deploy Airflow

Do not run `helmfile apply` until the `snowflake-conn` Secret from the previous
section exists. The Airflow pods reference that Secret when they start.

```bash
# 1. Confirm the Snowflake Secret created above exists
kubectl -n airflow get secret snowflake-conn -o name

# 2. Review and deploy
helmfile diff
helmfile apply
```

Helmfile will pull the chart and spin up all pods. First run takes ~3 minutes.

After the scheduler is ready, verify the connection before triggering the DAG:

```bash
kubectl -n airflow rollout status deployment/airflow-scheduler
kubectl -n airflow exec deployment/airflow-scheduler -- \
  airflow connections test snowflake_default
```

If you update the Secret without using the wizard, restart the pods that
consume it. Secret-backed environment variables do not change inside an
already-running pod:

```bash
kubectl -n airflow rollout restart deployment/airflow-scheduler
kubectl -n airflow rollout restart deployment/airflow-api-server
kubectl -n airflow rollout restart deployment/airflow-dag-processor
kubectl -n airflow rollout restart statefulset/airflow-triggerer
```

## Watch pods come up

```bash
kubectl get pods -n airflow -w
```

You want to see:
- `airflow-api-server-*`  Running
- `airflow-scheduler-*`   Running
- `airflow-postgresql-*`  Running

## Open the UI

```bash
kubectl port-forward svc/airflow-api-server 8080:8080 -n airflow
```

Then open http://localhost:8080  
Default login: **admin / admin**

The Airflow image must contain `apache-airflow-providers-snowflake`; otherwise
the DAG import will fail at `SnowflakeHook`. For anything beyond local learning,
build a custom Airflow image with that provider installed instead of installing
packages when a pod starts.

## Add a DAG

Drop a `.py` file into `airflow/dags/`.  
The scheduler polls every 30 seconds — the DAG appears in the UI automatically.

## Teardown

```bash
helmfile destroy           # remove Airflow
kind delete cluster --name data-platform
```

To also remove the dedicated Snowflake database, warehouse, and role, open a
Snowflake worksheet as a user with `SYSADMIN` and `SECURITYADMIN` privileges
and run [`snowflake/cleanup.sql`](snowflake/cleanup.sql). The cleanup is
destructive: it permanently drops `WEATHER_DB` and all data it contains. It
does not drop the `AIRFLOW_SERVICE` user because that user may have existed
before this project.
