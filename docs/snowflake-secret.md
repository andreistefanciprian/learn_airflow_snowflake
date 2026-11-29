# Create the Snowflake connection Secret

Airflow reads the `snowflake_default` connection from the Kubernetes Secret
`snowflake-conn`. The Secret must contain a key named `connection_uri`, whose
value is an Airflow connection JSON document.

Use either method below. The interactive method is preferred because it never
writes the Snowflake programmatic access token (PAT) to disk.

## Before you begin

Create a Snowflake service user named `AIRFLOW_SERVICE`, or choose an existing
service user. Programmatic access tokens for service users must satisfy your
Snowflake network and authentication policies.

Open a Snowflake SQL worksheet, update `AIRFLOW_USER` if necessary, and run
[`../snowflake/setup.sql`](../snowflake/setup.sql). It creates the database,
raw/curated/analytics schemas and tables, least-privilege role, and an
auto-suspending `XSMALL` warehouse. The DAG performs DML only.

Find the account identifier:

```sql
SELECT CURRENT_ORGANIZATION_NAME() || '-' || CURRENT_ACCOUNT_NAME();
```

Keep the hyphen in the returned `ORG-ACCOUNT` value. The `ORG.ACCOUNT` form
produces an invalid hostname for this connector configuration.

As `SECURITYADMIN`, create a PAT for the same service user and restrict it to
the role created by `setup.sql`:

```sql
USE ROLE SECURITYADMIN;

ALTER USER AIRFLOW_SERVICE
  ADD PROGRAMMATIC ACCESS TOKEN AIRFLOW_LOCAL
  ROLE_RESTRICTION = 'AIRFLOW_WEATHER_ROLE'
  DAYS_TO_EXPIRY = 15;
```

Copy `token_secret` from the result immediately; Snowflake displays it only
once. You can inspect its status later without revealing its value:

```sql
SHOW USER PROGRAMMATIC ACCESS TOKENS FOR USER AIRFLOW_SERVICE;
```

Create the `airflow` namespace and obtain the following values:

- Snowflake account identifier in `ORG-ACCOUNT` format
- service user name (this project uses `AIRFLOW_SERVICE`)
- a Snowflake PAT for that user
- database, schema, warehouse, and role names

Run all commands below from the repository root. Kubernetes Secret values are
base64-encoded, not encrypted. Do not commit exported Secret manifests or a
completed connection JSON file.

## Method 1: interactive setup wizard

The wizard prompts for the account identifier and reads the PAT with hidden
input. It constructs the JSON in memory and pipes the resulting Secret directly
to the local Kind cluster:

```bash
./scripts/configure-snowflake.sh
```

The wizard also restarts existing Airflow workloads so they receive the updated
environment variable. This method requires `kubectl`, `python3`, the
`kind-data-platform` context, and an existing `airflow` namespace.

The connection supplies the PAT through Airflow's password field and does not
set `authenticator`, matching Snowflake's PAT-as-password mode and the Airflow
provider's connection mapping.

## Method 2: connection JSON file

Copy the safe example to the ignored local filename:

```bash
cp docs/snowflake-conn.example.json snowflake-conn.json
chmod 600 snowflake-conn.json
```

Edit `snowflake-conn.json` and replace the placeholder account and PAT. Keep
`conn_type` set to `snowflake`. The completed file has this shape:

```json
{
  "conn_type": "snowflake",
  "login": "AIRFLOW_SERVICE",
  "password": "REPLACE_WITH_SNOWFLAKE_PAT",
  "schema": "RAW",
  "extra": {
    "account": "YOUR_ORG-YOUR_ACCOUNT",
    "database": "WEATHER_DB",
    "warehouse": "AIRFLOW_WEATHER_WH",
    "role": "AIRFLOW_WEATHER_ROLE"
  }
}
```

Create or update the Kubernetes Secret from the file:

```bash
kubectl -n airflow create secret generic snowflake-conn \
  --from-file=connection_uri=snowflake-conn.json \
  --dry-run=client -o yaml | kubectl apply -f -
```

The repository `.gitignore` excludes `snowflake-conn.json`, but verify it is
not staged before committing:

```bash
git status --short
git check-ignore -v snowflake-conn.json
```

## Restore an exported Secret

If you previously exported a working Secret for a local cluster recreation,
restore it without generating another PAT:

```bash
chmod 600 snowflake-conn-secret.yaml
kubectl apply -f snowflake-conn-secret.yaml
```

The manifest contains the live PAT. It is ignored by Git and must not be shared
or committed.

After applying the Secret, restart workloads that are already running:

```bash
kubectl -n airflow rollout restart deployment/airflow-scheduler
kubectl -n airflow rollout restart deployment/airflow-api-server
kubectl -n airflow rollout restart deployment/airflow-dag-processor
kubectl -n airflow rollout restart statefulset/airflow-triggerer
```

## Verify the connection

Confirm the Secret exists without printing its value:

```bash
kubectl -n airflow get secret snowflake-conn -o name
```

Optionally inspect the connection fields without displaying the password
(requires `jq`):

```bash
kubectl -n airflow get secret snowflake-conn \
  -o jsonpath='{.data.connection_uri}' | \
  base64 --decode | \
  jq 'del(.password)'
```

Once the scheduler is ready, test the Airflow connection:

```bash
kubectl -n airflow exec deployment/airflow-scheduler -- \
  airflow connections test snowflake_default
```

If a PAT or completed connection file is accidentally committed or shared,
revoke the PAT in Snowflake immediately, create a replacement, update the
Kubernetes Secret, and remove the credential from Git history.
