FROM apache/airflow:3.1.0 AS airflow

FROM airflow

USER root
# Requirements are installed here to ensure they will be cached.
COPY ./requirements/ /tmp/requirements/
COPY --chmod=+x ./scripts/airflow-init.sh /

USER airflow
# Install Python dependencies.
RUN bash -c "pip install -v --no-cache-dir \"apache-airflow==${AIRFLOW_VERSION}\" -r /tmp/requirements/requirements.txt --log /home/airflow/pip.log"

# Provider do Airflow para o Snowflake (SnowflakeHook usado na carga do RAW).
RUN pip install --no-cache-dir apache-airflow-providers-snowflake

# dbt vive num venv próprio para não brigar com as dependências do Airflow.
# As DAGs chamam /home/airflow/dbt_venv/bin/dbt. Versões fixadas (as validadas no projeto);
# um único pip install deixa o resolvedor escolher um conjunto consistente.
RUN python -m venv /home/airflow/dbt_venv \
    && /home/airflow/dbt_venv/bin/pip install --no-cache-dir \
         "dbt-core==1.13.0b1" \
         "dbt-bigquery==1.12.4" \
         "dbt-snowflake==1.12.6"
