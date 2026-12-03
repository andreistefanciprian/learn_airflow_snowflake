FROM apache/airflow:3.2.2

COPY --chown=airflow:root requirements-dbt.txt /tmp/requirements-dbt.txt
RUN python -m pip install --no-cache-dir -r /tmp/requirements-dbt.txt

COPY --chown=airflow:root dbt /opt/airflow/dbt
