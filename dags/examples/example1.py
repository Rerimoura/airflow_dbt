from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from datetime import datetime

# Definindo o DAG
dag = DAG(
    dag_id='exemplo_bash_operator_v1',
    description='DAG simples com BashOperator (3 operadores)',
    start_date=datetime(2025, 10, 22),
    catchup=False,
)


# Etapa 1: Criando um diretório
criar_diretorio = BashOperator(
    task_id='criar_diretorio',
    bash_command='mkdir -p /tmp/airflow_exemplo',
    dag=dag,
)


# Etapa 2: Salvando lista de arquivos em / no arquivo.txt
salvar_lista_arquivos = BashOperator(
    task_id='salvar_lista_arquivos',
    bash_command='ls / > /tmp/airflow_exemplo/arquivo.txt',
    dag=dag,
)

# Etapa 3: Imprimindo a lista de arquivos com echo
imprimir_lista_arquivos = BashOperator(
    task_id='imprimir_lista_arquivos',
    bash_command='cat /tmp/airflow_exemplo/arquivo.txt | xargs echo',
    dag=dag,
)

criar_diretorio >> salvar_lista_arquivos >> imprimir_lista_arquivos
