from airflow import DAG
import sys
import os
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

sys.path.append(os.path.dirname(__file__))
from utils.pagination import next_page
from utils.auth import get_schiphol_token, SCHIPHOL_HEADERS
from aircrafttypes_help import transform_aircrafttypes, load_aircrafttypes

from pendulum import datetime, duration

with DAG(
    dag_id="schiphol_aircrafttypes",
    start_date=datetime(2026, 11, 1, tz="America/Sao_Paulo"),
    schedule="10 3 * * 0",                      # domingo, 03:10 (Brasília)
    default_args={
        "retries": 3,
        "retry_delay": duration(seconds=60)
    },
    catchup=False,
    max_active_runs=1,
) as dag:
    get_token = PythonOperator(
        task_id="get_token",
        python_callable=get_schiphol_token,
    )

    extract = HttpOperator(
        task_id="extract",
        http_conn_id="schiphol_conn",
        endpoint="aircrafttypes",
        method="GET",
        headers=SCHIPHOL_HEADERS,
        pagination_function=next_page,
        log_response=False,
        extra_options={"timeout": (10, 60)},
    )

    transform = PythonOperator(
        task_id="transform",
        python_callable=transform_aircrafttypes,
    )

    create_table = SQLExecuteQueryOperator(
        task_id="create_aircraft_table",
        conn_id="schiphol_db",
        sql="sql/create_table_aircrafttypes.sql"
    )

    load = PythonOperator(
        task_id="load",
        python_callable=load_aircrafttypes,
        op_kwargs={"conn_id": "schiphol_db"}
    )

    create_table >> get_token >> extract >> transform >> load