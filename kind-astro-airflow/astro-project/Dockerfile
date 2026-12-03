# Astro Runtime 3.2-14 = Airflow 3.2.2. Airflow 3.x Runtime images are published
# at astrocrpublic.azurecr.io/runtime. The non-base tag runs ONBUILD steps that
# copy this project into /usr/local/airflow and install packages.txt and
# requirements.txt, so both files must exist.
FROM astrocrpublic.azurecr.io/runtime:3.2-14

USER root

# dbt lives in its own virtualenv so its pins (dbt-core, snowflake-connector,
# cryptography) cannot conflict with the packages Astro Runtime pins for Airflow.
COPY requirements-dbt.txt /tmp/requirements-dbt.txt
RUN python -m venv /opt/dbt-venv \
    && /opt/dbt-venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt \
    && rm /tmp/requirements-dbt.txt \
    && ln -s /opt/dbt-venv/bin/dbt /usr/local/bin/dbt

# The DAG hard-codes /opt/airflow/dbt (project) and /opt/airflow/dbt/runtime
# (profiles) and calls the plain `dbt` executable. Astro Runtime's home is
# /usr/local/airflow, so the project is copied to the path the DAG expects.
RUN mkdir -p /opt/airflow
COPY --chown=astro:0 include/dbt /opt/airflow/dbt

# Astro Private Cloud runs Deployment containers with a read-only root
# filesystem; only /tmp and /usr/local/airflow are writable. dbt writes its
# compiled output and logs under the project directory by default, so point
# them at /tmp. Disabling usage stats stops dbt from writing .user.yml into
# the profiles directory.
ENV DBT_TARGET_PATH=/tmp/dbt-target \
    DBT_LOG_PATH=/tmp/dbt-logs \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false

USER astro
