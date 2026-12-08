from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.python import PythonOperator

import sys
import os

sys.path.append(os.path.dirname(__file__))
from utils.pagination import next_page
from utils.auth import get_schiphol_token, SCHIPHOL_HEADERS
from destinations_help import transform_destinations, load_destinations

import pendulum

with DAG(
    dag_id="schiphol_destinations",
    catchup=False,
    schedule="20 3 * * 0",                          # a cada 4 horas
    start_date=pendulum.datetime(2026, 11, 1, tz="America/Sao_Paulo"),
    max_active_runs=1,                               # não deixa duas execuções sobrepostas
) as dag:
    create_table = SQLExecuteQueryOperator(
        task_id="create_destinations_table",
        conn_id="schiphol_db",
        sql="sql/create_table_destinations.sql",
    )

    get_token = PythonOperator(
        task_id="get_token",
        python_callable=get_schiphol_token,
    )

    extract = HttpOperator(
        task_id="extract",
        http_conn_id="schiphol_conn",
        endpoint="destinations",
        method='GET',
        headers=SCHIPHOL_HEADERS,
        pagination_function=next_page,
        log_response=True,
    )

    transform = PythonOperator(
        task_id="transform",
        python_callable=transform_destinations,
        
    )

    load = PythonOperator(
        task_id="load",
        python_callable=load_destinations,
        op_kwargs={"conn_id": "schiphol_db"},
    )

    create_table >> get_token >> extract >> transform >> load