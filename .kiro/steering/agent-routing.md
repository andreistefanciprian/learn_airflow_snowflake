---
inclusion: always
---
# Agent routing

This repository has three project agents in `.kiro/agents/`. For work that
falls in an agent's area, hand it to that agent instead of doing it directly.

| Work | Agent | Files |
| --- | --- | --- |
| Cluster, Helm, image, PV/PVC, build and teardown commands | `k8s-deployment` | In `kind-airflow/`: `kind-config.yaml`, `helmfile.yaml`, `values/`, `*-pvc.yaml`, `logs-pv.yaml`, `Dockerfile`, `.dockerignore`. In `kind-astro-airflow/`: `kind-config.yaml`, `helmfile.yaml`, `values/`, `manifests/`, `scripts/`, `astro-project/Dockerfile`, `astro-project/.dockerignore`, `astro-project/packages.txt` |
| DAGs, dbt, Snowflake SQL, Snowflake connection script | `data-pipeline` | In `kind-airflow/`: `dags/`, `dbt/`, `snowflake/`, `scripts/configure-snowflake.sh`, `docs/snowflake-conn.example.json`, `requirements-dbt.txt`. In `kind-astro-airflow/astro-project/`: `dags/`, `include/`, `requirements*.txt` |
| Documentation | `docs-sync` | `README.md`, `kind-airflow/README.md`, `kind-airflow/dbt/README.md`, `kind-airflow/docs/*.md`, `kind-astro-airflow/README.md`, `kind-astro-airflow/docs/*.md` |

## Layout

`kind-airflow/` (plain Airflow on kind) is the source of truth for the DAG and
dbt project. `kind-astro-airflow/` (Astro Private Cloud on kind) runs a
byte-identical copy of `weather_pipeline.py` and a mirrored copy of the dbt
project. A pipeline change goes to `data-pipeline` once, and it updates both.

## Rules

- Route first. Before you read files or run commands for work in an agent's
  area, decide which agent owns it and hand the task over. Read only what you
  need to choose the agent.
- Start an agent with `invoke_sub_agent`, passing the full task and the design
  decisions already made. If the call fails, for example "agent not found",
  tell the user in one line. Then read `.kiro/agents/<name>.json` and follow its
  prompt and write scope yourself.
- A change that touches two areas goes to both agents, one after the other.
  For example, a new dbt dependency needs `data-pipeline` for
  `requirements-dbt.txt` and `k8s-deployment` for the image rebuild steps.
- `docs-sync` is the only agent that edits Markdown docs. The other agents
  end their report with what the docs must cover.
- After any change to infra, DAGs, dbt, Snowflake SQL, or scripts in either
  folder, run
  `docs-sync` once at the end. Skip it only when no documented command, name,
  path, schedule, table, or step changed. The `Stop` hook in
  `.kiro/hooks/docs-sync-on-change.json` reminds you when relevant files
  changed.
- Do not edit another agent's files directly. Ask the owning agent.
- Documentation describes the current setup as a first run. The setup is torn
  down and rebuilt, never upgraded, so docs and code contain no migration or
  upgrade steps.
