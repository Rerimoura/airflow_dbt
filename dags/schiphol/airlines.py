from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.python import PythonOperator
import sys
import os

sys.path.append(os.path.dirname(__file__))
from utils.pagination import next_page
from utils.auth import get_schiphol_token, SCHIPHOL_HEADERS
from airlines_help import transform_airlines, load_airlines

import pendulum


with DAG(
    dag_id="schiphol_airlines",
    catchup=False,
    schedule="0 3 * * 0",                          # a cada 4 horas
    start_date=pendulum.datetime(2026, 11, 1, tz="America/Sao_Paulo"),
    max_active_runs=1,                               # não deixa duas execuções sobrepostas
) as dag:
    create_table = SQLExecuteQueryOperator(
        task_id="create_airlines_table",
        conn_id="schiphol_db",
        sql="sql/create_table_airlines.sql"
    )

    get_token = PythonOperator(
        task_id="get_token",
        python_callable=get_schiphol_token,
    )

    extract = HttpOperator(
        task_id="extract",
        http_conn_id="schiphol_conn",
        endpoint="airlines",
        method="GET",
        headers=SCHIPHOL_HEADERS,
        pagination_function=next_page,
        log_response=True
    )

    transform = PythonOperator(
        task_id="transform",
        python_callable=transform_airlines,
        
    )

    load = PythonOperator(
        task_id="load",
        python_callable=load_airlines,
        op_kwargs={"conn_id": "schiphol_db"},
    )


    create_table >> get_token >> extract >> transform >> load