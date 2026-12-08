# Snowflake: setup de referência

Script que prepara o Snowflake para o pipeline: banco, warehouse, duas roles (uma para o Airflow/dbt, outra só de leitura para o BI) e dois usuários. Rode como `ACCOUNTADMIN`, uma vez. Ajuste nomes e troque as senhas de exemplo.

```sql
USE ROLE ACCOUNTADMIN;

-- Compute e armazenamento
CREATE WAREHOUSE IF NOT EXISTS WH_SCHIPHOL
  WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE;
CREATE DATABASE IF NOT EXISTS SCHIPHOL;
CREATE SCHEMA IF NOT EXISTS SCHIPHOL.RAW;

-- Roles
CREATE ROLE IF NOT EXISTS SCHIPHOL_ETL;   -- Airflow e dbt (escrita)
CREATE ROLE IF NOT EXISTS SCHIPHOL_BI;    -- Power BI (somente leitura)
GRANT ROLE SCHIPHOL_ETL TO ROLE ACCOUNTADMIN;   -- para testar no worksheet com essa role
GRANT ROLE SCHIPHOL_BI  TO ROLE ACCOUNTADMIN;

GRANT USAGE, OPERATE ON WAREHOUSE WH_SCHIPHOL TO ROLE SCHIPHOL_ETL;
GRANT USAGE          ON WAREHOUSE WH_SCHIPHOL TO ROLE SCHIPHOL_BI;

-- ETL: lê e escreve no RAW e cria os schemas do dbt
GRANT USAGE, CREATE SCHEMA ON DATABASE SCHIPHOL TO ROLE SCHIPHOL_ETL;
GRANT ALL PRIVILEGES ON SCHEMA SCHIPHOL.RAW TO ROLE SCHIPHOL_ETL;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA SCHIPHOL.RAW TO ROLE SCHIPHOL_ETL;
GRANT ALL PRIVILEGES ON FUTURE TABLES IN SCHEMA SCHIPHOL.RAW TO ROLE SCHIPHOL_ETL;

-- BI: só leitura, inclusive nos schemas que o dbt ainda vai criar
GRANT USAGE ON DATABASE SCHIPHOL TO ROLE SCHIPHOL_BI;
GRANT USAGE ON ALL SCHEMAS IN DATABASE SCHIPHOL TO ROLE SCHIPHOL_BI;
GRANT USAGE ON FUTURE SCHEMAS IN DATABASE SCHIPHOL TO ROLE SCHIPHOL_BI;
GRANT SELECT ON ALL TABLES  IN DATABASE SCHIPHOL TO ROLE SCHIPHOL_BI;
GRANT SELECT ON FUTURE TABLES IN DATABASE SCHIPHOL TO ROLE SCHIPHOL_BI;
GRANT SELECT ON ALL VIEWS   IN DATABASE SCHIPHOL TO ROLE SCHIPHOL_BI;
GRANT SELECT ON FUTURE VIEWS IN DATABASE SCHIPHOL TO ROLE SCHIPHOL_BI;

-- Usuários (troque as senhas; nunca commite)
CREATE USER IF NOT EXISTS SVC_AIRFLOW PASSWORD = '<troque>' DEFAULT_ROLE = SCHIPHOL_ETL
  DEFAULT_WAREHOUSE = WH_SCHIPHOL MUST_CHANGE_PASSWORD = FALSE;
CREATE USER IF NOT EXISTS POWERBI_USER PASSWORD = '<troque>' DEFAULT_ROLE = SCHIPHOL_BI
  DEFAULT_WAREHOUSE = WH_SCHIPHOL MUST_CHANGE_PASSWORD = FALSE;
GRANT ROLE SCHIPHOL_ETL TO USER SVC_AIRFLOW;
GRANT ROLE SCHIPHOL_BI  TO USER POWERBI_USER;

-- Timestamps do RAW em UTC, iguais aos do BigQuery
ALTER USER SVC_AIRFLOW SET TIMEZONE = 'UTC';
```

## Conexão no Airflow

*Admin → Connections → Add*, tipo **Snowflake**, id `snowflake_default`:

| Campo | Valor |
|---|---|
| Login / Password | `SVC_AIRFLOW` e a senha |
| Schema | `RAW` |
| Extra Fields: Account | `ORG-CONTA` (sem `.snowflakecomputing.com`) |
| Extra Fields: Warehouse, Database, Role | `WH_SCHIPHOL`, `SCHIPHOL`, `SCHIPHOL_ETL` |

Para o dbt, as mesmas credenciais vão em `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER` e `SNOWFLAKE_PASSWORD` no `.env` (o `docker-compose.override.yaml` repassa ao worker). Para conferir: `airflow connections get snowflake_default -o json`.

## Teste rápido do dbt no Snowflake

```bash
docker exec schiphol-airflow-worker-1 bash -c \
 'cd /opt/airflow/dags/dbt_schiphol && /home/airflow/dbt_venv/bin/dbt build --profiles-dir . --target snowflake --target-path target_sf --log-path logs_sf'
```

Os schemas gerados são `SCHIPHOL_DBT_STAGING` e `SCHIPHOL_DBT_MARTS`.
