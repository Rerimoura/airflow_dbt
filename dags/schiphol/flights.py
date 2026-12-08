
import sys
import sys
import os
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import timedelta   # no topo do arquivo, junto dos imports
from airflow import DAG

sys.path.append(os.path.dirname(__file__))

from flights_help import load_flights, transform_flights
from utils.pagination import next_page
from utils.auth import get_schiphol_token, SCHIPHOL_HEADERS
import pendulum


with DAG(
    dag_id="schiphol_flights",
    schedule="0 */4 * * *",                          # a cada 4 horas
    start_date=pendulum.datetime(2026, 11, 1, tz="America/Sao_Paulo"),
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
        endpoint="flights",
        method='GET',
        headers=SCHIPHOL_HEADERS,
        pagination_function=next_page,
        log_response=False,
        extra_options={"timeout": (10, 60)},   # 10 s para conectar, 60 s para ler
        retries=3,
        retry_delay=timedelta(seconds=30),
    )

    transform = PythonOperator(
        task_id="transform",
        python_callable=transform_flights,
        
    )

    create_table = SQLExecuteQueryOperator(
        task_id="create_flights_table",
        conn_id="schiphol_db",
        sql="sql/create_table_flights.sql",
    )

    load = PythonOperator(
        task_id="load",
        python_callable=load_flights,
        op_kwargs={"conn_id": "schiphol_db"},
    )


    create_table >> get_token >> extract >> transform >> load # type: ignore