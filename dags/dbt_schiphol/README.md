# Schiphol: BigQuery + dbt

Camada analítica do pipeline. O Airflow extrai a API e grava no PostgreSQL; a DAG `schiphol_to_bigquery`
copia as tabelas para o BigQuery (dataset `schiphol_raw`) e roda o dbt.

```
API Schiphol → Airflow → PostgreSQL → BigQuery (schiphol_raw) → dbt staging (view) → marts (table) → BI
```

## Modelos

| Camada | Modelo | O que faz |
| --- | --- | --- |
| staging | `stg_flights` | Um registro por id de voo da API (salvaguarda contra repetidos) |
| staging | `stg_airlines`, `stg_aircrafttypes`, `stg_destinations` | Padroniza códigos e remove repetidos |
| marts | `dim_airlines`, `dim_aircraft_types`, `dim_destinations` | Dimensões |
| marts | `fct_flights` | Um registro por voo (`flight_id`), com atraso em minutos |
| marts | `mart_airline_daily` | Voos e atraso médio por companhia, dia e direção (para o dashboard) |

Testes: `unique`, `not_null`, `accepted_values` e `relationships` (os de relacionamento estão como `warn`,
porque a API de companhias pode não cobrir todos os prefixos de voo).

## Configuração

1. **Google Cloud**: crie um projeto, abra o BigQuery (modo sandbox, sem cartão) e crie uma conta de serviço
   com os papéis *BigQuery Data Editor* e *BigQuery Job User*. Baixe a chave JSON.
2. **Chave fora do Git**: salve em `secrets/gcp-sa.json` (pasta na raiz do projeto) e adicione ao `.gitignore`:
   ```
   secrets/
   dags/dbt_schiphol/target/
   dags/dbt_schiphol/dbt_packages/
   ```
3. **Variáveis**: copie `.env.example` para `.env` e preencha `GCP_PROJECT_ID`.
4. **dbt na imagem**: acrescente ao final do `Dockerfile` (virtualenv próprio, para não conflitar com as
   dependências do Airflow) e rode `docker compose build`:
   ```dockerfile
   RUN python -m venv /home/airflow/dbt_venv \
    && /home/airflow/dbt_venv/bin/pip install --no-cache-dir "dbt-bigquery~=1.10"
   ```
5. **Conexão no Airflow**: crie `google_cloud_default` (tipo *Google Cloud*) sem preencher keyfile. A autenticação
   vem de `GOOGLE_APPLICATION_CREDENTIALS`, definida em `docker-compose.override.yaml`.
6. Suba (`docker compose up -d`) e dispare a DAG `schiphol_to_bigquery` depois que as DAGs de extração rodarem.

## Limites do BigQuery sandbox

Sem DML, então não use modelos `incremental` (usam `MERGE`) nem scripts com `INSERT`/`UPDATE`. Todas as
tabelas e views expiram em 60 dias, e a DAG as recria a cada execução. Para guardar o histórico por mais
tempo, ative o faturamento: o uso dentro da cota gratuita continua sem custo.

## Comandos úteis (dentro do container do worker)

```bash
/home/airflow/dbt_venv/bin/dbt build --project-dir /opt/airflow/dags/dbt_schiphol --profiles-dir /opt/airflow/dags/dbt_schiphol
/home/airflow/dbt_venv/bin/dbt docs generate --project-dir /opt/airflow/dags/dbt_schiphol --profiles-dir /opt/airflow/dags/dbt_schiphol
```

O `dbt docs generate` + `dbt docs serve` mostram o grafo de linhagem, bom para um print no portfólio.
