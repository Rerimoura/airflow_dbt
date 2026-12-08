import os
import sys

import pendulum
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from pendulum import duration

sys.path.append(os.path.dirname(__file__))
from bigquery_help import TABLE_SCHEMAS, load_table_to_bigquery
from snowflake_help import load_table_to_snowflake

DBT_DIR = "/opt/airflow/dags/dbt_schiphol"
DBT_BIN = "/home/airflow/dbt_venv/bin/dbt"  # dbt fica em um virtualenv próprio (ver Dockerfile)
DBT_ARGS = f"--project-dir {DBT_DIR} --profiles-dir {DBT_DIR}"

# O dbt no Snowflake usa pastas de saída próprias (target_sf e logs_sf) para não
# colidir com o dbt do BigQuery, já que os dois rodam ao mesmo tempo no mesmo projeto.
DBT_ARGS_SF = f"{DBT_ARGS} --target snowflake --target-path target_sf --log-path logs_sf"

# Mude para True depois de portar os modelos dbt para Snowflake (e ter o
# target "snowflake" no profiles.yml). Enquanto estiver False, o DAG só
# carrega o RAW no Snowflake e não roda o dbt lá.
RUN_DBT_SNOWFLAKE = True

with DAG(
    dag_id="schiphol_to_bigquery",
    description=(
        "Copia as tabelas do PostgreSQL para o BigQuery e para o Snowflake e roda o dbt "
        "(staging, marts e testes) em cada warehouse."
    ),
    catchup=False,
    default_args={"retries": 2, "retry_delay": duration(seconds=60)},
    tags=["schiphol", "bigquery", "snowflake", "dbt"],
    schedule="30 23 * * *",                          # diariamente às 23:30 (Brasília)
    start_date=pendulum.datetime(2026, 11, 1, tz="America/Sao_Paulo"),
    max_active_runs=1,                               # não deixa duas execuções sobrepostas
) as dag:

    # ---------- Ramo BigQuery ----------
    load_tasks = [
        PythonOperator(
            task_id=f"load_{table}_to_bigquery",
            python_callable=load_table_to_bigquery,
            op_kwargs={"table": table},
        )
        for table in TABLE_SCHEMAS
    ]

    # Roda modelos e testes (dbt build) de uma vez.
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"{DBT_BIN} build {DBT_ARGS}",
    )

    dbt_source_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=f"{DBT_BIN} source freshness {DBT_ARGS}",
    )

    load_tasks >> dbt_build >> dbt_source_freshness  # type: ignore

    # ---------- Ramo Snowflake (independe do BigQuery: uma falha não derruba a outra) ----------
    sf_load_tasks = [
        PythonOperator(
            task_id=f"load_{table}_to_snowflake",
            python_callable=load_table_to_snowflake,
            op_kwargs={"table": table},
        )
        for table in TABLE_SCHEMAS
    ]

    if RUN_DBT_SNOWFLAKE:
        dbt_build_snowflake = BashOperator(
            task_id="dbt_build_snowflake",
            bash_command=f"{DBT_BIN} build {DBT_ARGS_SF}",
        )

        dbt_source_freshness_snowflake = BashOperator(
            task_id="dbt_source_freshness_snowflake",
            bash_command=f"{DBT_BIN} source freshness {DBT_ARGS_SF}",
        )

        sf_load_tasks >> dbt_build_snowflake >> dbt_source_freshness_snowflake  # type: ignore