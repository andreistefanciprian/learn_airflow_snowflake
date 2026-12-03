# Astro Private Cloud on kind — local learning setup

Astro Private Cloud (APC) 2.1.3 on a local [kind](https://kind.sigs.k8s.io/) cluster, deployed with Helmfile. It runs the same Open-Meteo → Snowflake → dbt weather pipeline as [`kind-airflow/`](../kind-airflow/README.md).

This is a local test environment, not a production or trial-cloud deployment. The platform serves its UI and API over `localtest.me` — a public wildcard domain that resolves every `*.localtest.me` name to `127.0.0.1`. That lets the browser, the Astro CLI, and the platform's own components reach each other by hostname without editing `/etc/hosts` on the host. Because the platform builds token-realm and redirect URLs without a port number, nginx is exposed on the standard ports 80 and 443 instead of using `kubectl port-forward`.

## What is turned off

Monitoring (Prometheus, Grafana, Alertmanager) and logging (Elasticsearch, Vector) are disabled to stay within Docker Desktop's memory limits.

- No metrics views in the Astro UI.
- Task logs do not appear in the Airflow UI. Read them with `kubectl logs` on the deployment pods (shown in [Read task logs](#7-read-task-logs) below).

## Prerequisites

- kind, kubectl, helm, helmfile, openssl — all available via Homebrew
- Docker Desktop — set memory to **11–12 GiB** in Settings → Resources before building
- Astro CLI — installed in step 1 of Build
- A Snowflake service user and programmatic access token (PAT)

Only one kind cluster fits in Docker's default memory at a time. If `kind-airflow/` is running, tear it down first.

## Build

> **Note:** the APC chart's own local-development guide says its kind setup cannot create working Airflow deployments and recommends k3d instead. This setup differs — no Calico, different DNS and TLS handling — so it may work. The DNS checks in step 9 are the cheapest early test before spending time on deployment configuration.

Run all commands from `kind-astro-airflow/`. From the repo root:

```bash
cd kind-astro-airflow
```

### 1. Install the Astro CLI

```bash
brew tap astronomer/tap && brew install astronomer/tap/astro --without-podman
```

### 2. Raise Docker Desktop memory

Open Docker Desktop → Settings → Resources and set memory to at least 11 GiB. Apply and restart.

### 3. Generate the local CA and wildcard TLS certificate

The kind worker node and the platform pods both need to trust this CA. `*.pem` and `*.key` files are git-ignored.

```bash
mkdir -p certs

# Self-signed CA
openssl genrsa -out certs/ca.key 4096
openssl req -x509 -new -nodes -sha256 -days 365 \
  -key certs/ca.key -subj "/CN=astro-local-ca" -out certs/ca.pem

# Wildcard certificate covering localtest.me and *.localtest.me, signed by the CA
openssl genrsa -out certs/tls.key 4096
openssl req -new -key certs/tls.key -subj "/CN=localtest.me" -out certs/tls.csr
openssl x509 -req -days 365 -sha256 \
  -in certs/tls.csr -CA certs/ca.pem -CAkey certs/ca.key -CAcreateserial \
  -extfile <(printf 'subjectAltName=DNS:localtest.me,DNS:*.localtest.me\n') \
  -out certs/tls.pem
rm certs/tls.csr
```

### 4. Trust the CA on the Mac and restart Docker Desktop

```bash
sudo security add-trusted-cert -d -r trustRoot \
  -k /Library/Keychains/System.keychain certs/ca.pem
```

Then restart Docker Desktop. macOS reads the System keychain for TLS verification; Docker Desktop needs a restart to pick up the new entry.

### 5. Create the cluster and load Kubernetes secrets

```bash
kind create cluster --config kind-config.yaml
```

This creates a cluster named `astro-platform` (context `kind-astro-platform`) with one control-plane node and one worker. The worker mounts `certs/ca.pem` so containerd trusts the platform's local registry when pulling Airflow images. Ports 80 and 443 on `127.0.0.1` forward to the nginx NodePorts.

Create the namespace and load the TLS certificate and CA as Kubernetes Secrets:

```bash
kubectl config current-context          # should print kind-astro-platform
kubectl create namespace astronomer
kubectl -n astronomer create secret tls astronomer-tls \
  --cert=certs/tls.pem --key=certs/tls.key
kubectl -n astronomer create secret generic private-root-ca \
  --from-file=cert.pem=certs/ca.pem
```

### 6. Deploy the Astro platform

```bash
helmfile apply
```

The first install pulls many images and runs Helm hook Jobs (NATS stream setup, Houston database migration). The timeout is 20 minutes; it is normal for `helmfile apply` to take that long.

### 7. Wait for pods to be ready

```bash
kubectl -n astronomer get pods -w
```

Expected running pods once the platform is healthy:

| Pod prefix | Count |
| --- | --- |
| `astronomer-astro-ui` | 1 |
| `astronomer-houston` | 1 |
| `astronomer-houston-worker` | 1 |
| `astronomer-commander` | 1 |
| `astronomer-registry` | 1 |
| `astronomer-postgresql` | 1 |
| `astronomer-nats-0` | 1 |
| `astronomer-cp-nginx` | 1 |
| `astronomer-cp-nginx-default-backend` | 1 |

Completed hook Jobs (`Completed` status) are normal and can be ignored. If `astronomer-houston-worker` logs `NATS TIMEOUT` or `503` errors, restart both deployments:

```bash
kubectl -n astronomer rollout restart deployment astronomer-houston astronomer-houston-worker
```

### 8. Add hostnames to the worker node

The worker pulls Airflow images from `registry.localtest.me` and resolves platform API calls to `houston.localtest.me`. Because `localtest.me` resolves publicly to `127.0.0.1`, the worker would otherwise try to reach its own loopback instead of the nginx ClusterIP. Add the correct mapping to the worker's `/etc/hosts`:

```bash
NGINX_IP=$(kubectl -n astronomer get svc astronomer-cp-nginx \
  -o jsonpath='{.spec.clusterIP}')
docker exec astro-platform-worker \
  sh -c "echo '$NGINX_IP registry.localtest.me houston.localtest.me' >> /etc/hosts"
```

Repeat this after any Docker Desktop or node restart.

### 9. Verify DNS and TLS

From the Mac host:

```bash
curl --cacert certs/ca.pem https://houston.localtest.me/v1/healthz
```

From inside the cluster (any HTTP response, even 401, is a pass):

```bash
kubectl --context kind-astro-platform -n astronomer run dns --rm -it \
  --restart=Never --image=curlimages/curl \
  -- curl -skI https://houston.localtest.me/v1/
```

From the worker node:

```bash
docker exec astro-platform-worker curl -skI https://registry.localtest.me/v2/
```

**If the in-cluster pod check fails:** `localtest.me` resolves to `127.0.0.1` inside pods, which is the pod's own loopback and not the nginx service. Apply a CoreDNS rewrite rule to redirect the name to the nginx ClusterIP instead:

```bash
kubectl -n kube-system edit configmap coredns
```

In the `Corefile`, add this line just before the `kubernetes` block:

```
rewrite name regex (.*)\.localtest\.me astronomer-cp-nginx.astronomer.svc.cluster.local answer auto
```

Then restart CoreDNS:

```bash
kubectl -n kube-system rollout restart deployment coredns
```

> This CoreDNS fix is derived from Astronomer documentation and has not been tested on this setup.

## Run the weather DAG

Before deploying, run [`../kind-airflow/snowflake/setup.sql`](../kind-airflow/snowflake/setup.sql) in a Snowflake worksheet. It creates the database, schemas, tables, role, and warehouse. For PAT setup, see [`../kind-airflow/docs/snowflake-secret.md`](../kind-airflow/docs/snowflake-secret.md).

### 1. Sign up

Open `https://app.localtest.me` in a browser and register an account. The first user to register becomes System Admin. No email confirmation is required.

### 2. Log in with the Astro CLI

```bash
astro login localtest.me
```

### 3. Create a Workspace and a Deployment

In the UI:

- **New Workspace** — give it any name.
- **New Deployment** in that workspace:
  - Name: `weather`
  - DAG Deploy Method: **Image**
  - Executor: **Local**
  - Resources: smallest available
  - Image Version: **Astro Runtime 3.2-14** (matches the `Dockerfile`; if the exact string is not listed, choose the highest `3.2.x` entry)

Copy the Deployment ID shown after creation.

### 4. Build and push the Airflow image

```bash
cd astro-project
astro deploy <DEPLOYMENT-ID>
```

The CLI builds the image from `astro-project/Dockerfile` and pushes it to `registry.localtest.me`. Confirm the prompt to deploy.

### 5. Set the Snowflake connection

In the UI, open the Deployment → **Variables** and add a new variable:

- **Key:** `AIRFLOW_CONN_SNOWFLAKE_DEFAULT`
- **Value** (one-line JSON — replace the placeholders):

```json
{"conn_type":"snowflake","login":"<SERVICE_USER>","password":"<PAT>","schema":"RAW","extra":{"account":"<ORG>-<ACCOUNT>","database":"WEATHER_DB","warehouse":"AIRFLOW_WEATHER_WH","role":"AIRFLOW_WEATHER_ROLE"}}
```

Tick **Secret**, then click **Deploy changes**. Airflow reads `AIRFLOW_CONN_<CONN_ID>` as the connection with id `snowflake_default`, which is what the DAG uses.

### 6. Trigger the DAG

Click **Open Airflow** on the Deployment page. In the Airflow UI, find `weather_pipeline`, unpause it, and trigger a run. The pipeline fetches weather for Adelaide, Saarbrücken, Pașcani, and Lisbon by default. To try other cities, trigger with config in the UI:

```json
{"cities": ["Tokyo", "Lima"]}
```

The DAG also runs on its own schedule (hourly at minute 1) once it is unpaused.

### 7. Read task logs

Task logs do not appear in the Airflow UI because Elasticsearch is off. Find the deployment's namespace (its name starts with `astronomer-`):

```bash
kubectl --context kind-astro-platform get ns | grep astronomer-
```

Then read the scheduler logs (with the Local executor, task output goes to the scheduler):

```bash
kubectl --context kind-astro-platform \
  -n astronomer-<release-name> \
  logs deploy/<release-name>-scheduler --tail=200
```

The release name looks like `elementary-zenith-7243`. Add `-c <container>` if kubectl asks you to choose a container.

### Known unknowns

These steps are based on Astronomer documentation and have not been verified on this exact setup:

- **Image Version dropdown:** the exact string "Astro Runtime 3.2-14" may not appear; choose the highest `3.2.x` entry.
- **Airflow UI URL:** expected to be `https://deployments.localtest.me/<release-name>/airflow/` after clicking **Open Airflow**.
- **Deployment namespace pattern:** expected to be `astronomer-<release-name>` as shown above.
- **Connection env var format:** `AIRFLOW_CONN_SNOWFLAKE_DEFAULT` with the JSON value above is the standard Airflow pattern; APC may handle variable injection differently.

## Tear down

Confirm the context before destroying anything:

```bash
kubectl config current-context   # must print kind-astro-platform
```

Remove the platform and delete the cluster:

```bash
helmfile destroy
kind delete cluster --name astro-platform
```

`helmfile destroy` alone leaves the `astronomer` namespace, PVCs, and a Houston ConfigMap. Deleting the cluster is the real reset.

Remove the CA from the Mac keychain and delete the cert files:

```bash
sudo security delete-certificate -c astro-local-ca \
  /Library/Keychains/System.keychain
rm -rf certs
```

Run [`../kind-airflow/snowflake/cleanup.sql`](../kind-airflow/snowflake/cleanup.sql) in Snowflake to drop the database, warehouse, role, and weather data. It keeps the service user.
