---
inclusion: always
---
# Agent routing

This repository has three project agents in `.kiro/agents/`. For work that
falls in an agent's area, hand it to that agent instead of doing it directly.
If the agent cannot be run as a sub-agent, read its prompt in
`.kiro/agents/<name>.json` and follow it.

| Work | Agent | Files |
| --- | --- | --- |
| Cluster, Helm, image, PV/PVC, build and teardown commands | `k8s-deployment` | `kind-config.yaml`, `helmfile.yaml`, `values/`, `*-pvc.yaml`, `logs-pv.yaml`, `Dockerfile`, `.dockerignore` |
| DAGs, dbt, Snowflake SQL, Snowflake connection script | `data-pipeline` | `dags/`, `dbt/`, `snowflake/`, `scripts/configure-snowflake.sh`, `requirements-dbt.txt` |
| Documentation | `docs-sync` | `README.md`, `dbt/README.md`, `docs/*.md` |

## Rules

- A change that touches two areas goes to both agents, one after the other.
  For example, a new dbt dependency needs `data-pipeline` for
  `requirements-dbt.txt` and `k8s-deployment` for the image rebuild steps.
- After any change to infra, DAGs, dbt, Snowflake SQL, or scripts, run
  `docs-sync` once at the end. Skip it only when no documented command, name,
  path, schedule, table, or step changed.
- Do not edit another agent's files directly. Ask the owning agent.
- Documentation describes the current setup as a first run. The setup is torn
  down and rebuilt, never upgraded, so docs and code contain no migration or
  upgrade steps.
