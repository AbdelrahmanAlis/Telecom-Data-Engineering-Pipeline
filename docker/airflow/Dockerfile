# Airflow image + dbt in its OWN virtualenv.
# Why a venv: dbt and Airflow have conflicting dependencies, so we keep them apart
# and call dbt from DAGs with BashOperator: /home/airflow/dbt_venv/bin/dbt build ...
FROM apache/airflow:3.3.1

USER airflow
# TODO: after the first successful build, run `pip freeze` in the venv and pin dbt-postgres.
RUN python -m venv /home/airflow/dbt_venv \
 && /home/airflow/dbt_venv/bin/pip install --no-cache-dir dbt-postgres
