# Airflow weather pipeline — local learning sandbox

This repository has two independent setups that run the same Open-Meteo to
Snowflake to dbt pipeline on a local kind cluster.

| Folder | Setup |
| --- | --- |
| [`kind-airflow/`](kind-airflow/README.md) | Airflow 3.x, KubernetesExecutor, kind, Helmfile |
| [`kind-astro-airflow/`](kind-astro-airflow/README.md) | Astro Private Cloud 2.1.3 on kind |

Each folder is self-contained with its own build and tear-down path. Only one
kind cluster fits in Docker's default memory allocation at a time, so tear one
down before building the other.
