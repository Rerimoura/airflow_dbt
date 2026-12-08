from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime
from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

import random

# Função para gerar uma lista aleatória de números naturais maiores que zero
def gerar_numeros():
    numeros = [random.randint(1, 100) for _ in range(10)]  # Gerando 10 números aleatórios
    return numeros

# Função para filtrar números pares e ímpares
def filtrar_numeros(ti:RuntimeTaskInstance):
    numeros = ti.xcom_pull(task_ids='gerar_numeros', key='return_value')
    pares = [num for num in numeros if num % 2 == 0]
    impares = [num for num in numeros if num % 2 != 0]
    ti.xcom_push(key='pares', value=pares)
    ti.xcom_push(key='impares', value=impares)
    return pares, impares

# Função para gerar o relatório de porcentagem
def gerar_relatorio(ti:RuntimeTaskInstance):
    pares = ti.xcom_pull(task_ids='filtrar_numeros', key='pares')
    impares = ti.xcom_pull(task_ids='filtrar_numeros', key='impares')
    
    total = len(pares) + len(impares)
    if total == 0:
        porcentagem_pares = porcentagem_impares = 0
    else:
        porcentagem_pares = (len(pares) / total) * 100
        porcentagem_impares = (len(impares) / total) * 100

    print(f'Porcentagem de números pares: {porcentagem_pares:.2f}%')
    print(f'Porcentagem de números ímpares: {porcentagem_impares:.2f}%')


# Definindo o DAG com a estrutura 'with'
with DAG(
    dag_id='exemplo_python_operator_v2',
    description='DAG simples com PythonOperator (geração e filtragem de números)',
    start_date=datetime(2025, 10, 22),
    catchup=False,
) as dag:
    
    # Etapa 1: Gerar números aleatórios
    gerar_numeros_task = PythonOperator(
        task_id='gerar_numeros',
        python_callable=gerar_numeros,
    )

    # Etapa 2: Filtrar números pares e ímpares
    filtrar_numeros_task = PythonOperator(
        task_id='filtrar_numeros',
        python_callable=filtrar_numeros,
    )

    # Etapa 3: Gerar relatório de porcentagem
    gerar_relatorio_task = PythonOperator(
        task_id='gerar_relatorio',
        python_callable=gerar_relatorio,
    )

    # Definindo a ordem de execução das tarefas
    gerar_numeros_task >> filtrar_numeros_task >> gerar_relatorio_task

