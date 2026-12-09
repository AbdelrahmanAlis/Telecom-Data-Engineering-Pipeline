# Airflow image + dbt in its OWN virtualenv.
# Why a venv: dbt and Airflow have conflicting dependencies, so we keep them apart
# and call dbt from DAGs with BashOperator: /home/airflow/dbt_venv/bin/dbt build ...
FROM apache/airflow:3.3.1

USER airflow
RUN python -m venv /home/airflow/dbt_venv \
 && /home/airflow/dbt_venv/bin/pip install --no-cache-dir \
    dbt-core==1.13.0b1 \
    dbt-postgres==1.11.0 \
 && pip install --no-cache-dir pytest==9.2.0
