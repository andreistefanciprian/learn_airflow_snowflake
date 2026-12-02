"""A three-step test pipeline built with the DAG context manager."""

import logging

from airflow.sdk import DAG, get_current_context, task

log = logging.getLogger("airflow.task")


def _log_task(message: str, **details: str) -> None:
    """Write a searchable message with the current Airflow run context."""
    context = get_current_context()
    log.info(
        "[test_context_pipeline] %s | run_id=%s task_id=%s details=%s",
        message,
        context["run_id"],
        context["task"].task_id,
        details,
    )


with DAG(
    dag_id="test_context_pipeline",
) as test_context_pipeline:
    """Run three dependent tasks from start to finish."""

    @task
    def start() -> str:
        payload = "test payload"
        _log_task("Pipeline started", payload=payload)
        return payload

    @task
    def process(payload: str) -> str:
        result = payload.upper()
        _log_task("Payload processed", input=payload, output=result)
        return result

    @task
    def finish(result: str) -> None:
        _log_task("Pipeline finished", result=result)

    finish(process(start()))
