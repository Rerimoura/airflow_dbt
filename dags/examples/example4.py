from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow import DAG
from datetime import datetime
import json

def gerar_relatorio(**kwargs):
    ti = kwargs['ti']
    resposta_api = ti.xcom_pull(task_ids='obter_dados_api', key="return_value")
    
    todos = json.loads(resposta_api) 

    completos = len([todo for todo in todos if todo['completed']])
    nao_completos = len([todo for todo in todos if not todo['completed']])

    total_todos = len(todos)
    porcentagem_completos = (completos / total_todos) * 100 if total_todos > 0 else 0
    porcentagem_nao_completos = (nao_completos / total_todos) * 100 if total_todos > 0 else 0

    print(f'Porcentagem de todos completos: {porcentagem_completos:.2f}%')
    print(f'Porcentagem de todos não completos: {porcentagem_nao_completos:.2f}%')



# Definindo o DAG com o contexto 'with'
with DAG(
    dag_id='exemplo_http_operator_python_report',
    description='DAG com HttpOperator e PythonOperator para relatório de TODOS', # https://jsonplaceholder.typicode.com/
    start_date=datetime(2025, 10, 22),
    catchup=False,
) as dag:

    obter_dados_api = HttpOperator(
        task_id='obter_dados_api',
        http_conn_id="json_placeholder_api",
        endpoint="todos",
        method="GET",
        headers={"Content-Type": "application/json"},
        response_filter=lambda response: response.text,
        log_response=True,
    )

    gerar_relatorio_task = PythonOperator(
        task_id="gerar_relatorio",
        python_callable=gerar_relatorio
    )

    obter_dados_api >> gerar_relatorio_task
