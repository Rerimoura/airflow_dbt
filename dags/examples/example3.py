from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.python import BranchPythonOperator
from datetime import datetime

# Função de decisão
def decidir_caminho():
    from random import choice
    return choice(['fluxo_1', 'fluxo_2'])

# Função para tarefas do fluxo 1
def fluxo_1():
    print("Executando fluxo 1.")

# Função para tarefas do fluxo 2
def fluxo_2():
    print("Executando fluxo 2.")

# Definindo o DAG com o contexto 'with'
with DAG(
    dag_id='exemplo_branching',
    description='DAG com BranchPythonOperator',
    start_date=datetime(2025, 10, 22),
    catchup=False,
) as dag:

    # Etapa 1: Decisão de fluxo
    decidir = BranchPythonOperator(
        task_id='decidir_fluxo',
        python_callable=decidir_caminho,
    )

    # Fluxo 1
    fluxo_1_task = PythonOperator(
        task_id='fluxo_1',
        python_callable=fluxo_1,
    )

    # Fluxo 2
    fluxo_2_task = PythonOperator(
        task_id='fluxo_2',
        python_callable=fluxo_2,
    )

    # Definindo a ordem de execução
    decidir >> [fluxo_1_task, fluxo_2_task] # type: ignore
