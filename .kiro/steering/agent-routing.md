---
inclusion: always
---
# Agent routing

This repository has three project agents in `.kiro/agents/`. For work that
falls in an agent's area, hand it to that agent instead of doing it directly.

| Work | Agent | Files |
| --- | --- | --- |
| Cluster, Helm, image, PV/PVC, build and teardown commands | `k8s-deployment` | `kind-config.yaml`, `helmfile.yaml`, `values/`, `*-pvc.yaml`, `logs-pv.yaml`, `Dockerfile`, `.dockerignore` |
| DAGs, dbt, Snowflake SQL, Snowflake connection script | `data-pipeline` | `dags/`, `dbt/`, `snowflake/`, `scripts/configure-snowflake.sh`, `docs/snowflake-conn.example.json`, `requirements-dbt.txt` |
| Documentation | `docs-sync` | `README.md`, `dbt/README.md`, `docs/*.md` |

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
- After any change to infra, DAGs, dbt, Snowflake SQL, or scripts, run
  `docs-sync` once at the end. Skip it only when no documented command, name,
  path, schedule, table, or step changed. The `Stop` hook in
  `.kiro/hooks/docs-sync-on-change.json` reminds you when relevant files
  changed.
- Do not edit another agent's files directly. Ask the owning agent.
- Documentation describes the current setup as a first run. The setup is torn
  down and rebuilt, never upgraded, so docs and code contain no migration or
  upgrade steps.
