# Schiphol Flights Pipeline

🇺🇸 [Versão em inglês](README.en.md)

Pipeline de dados ponta a ponta com os voos do aeroporto de Amsterdã (Schiphol): **API com OAuth2 → Airflow → PostgreSQL → BigQuery e Snowflake → dbt → Looker Studio e Power BI**, tudo orquestrado por Airflow 3 em Docker.

Projeto prático da formação *Engenharia de Dados com Python* (Asimov Academy), estendido por mim com a camada em nuvem (BigQuery e Snowflake), a modelagem analítica (dbt, o mesmo projeto rodando nos dois warehouses) e dois dashboards sobre os mesmos marts. Portfólio: [rerissonmoura.com.br](https://www.rerissonmoura.com.br/)

> English summary: end-to-end data pipeline that pulls flight data from the Schiphol Public Flights API (OAuth2 client credentials), lands it in PostgreSQL, copies it to both BigQuery and Snowflake and models it with a single dbt project that runs on either warehouse (staging → marts, tests, source freshness). Orchestrated by Apache Airflow 3.1 (CeleryExecutor) on Docker Compose. Dashboards on the same marts in Looker Studio (BigQuery) and Power BI (Snowflake).

## Arquitetura

```mermaid
flowchart LR
    A["Schiphol Public Flights API v4<br/>OAuth2 · client credentials"] --> B["Airflow 3.1<br/>Celery + Redis · Docker"]
    B --> C[("PostgreSQL<br/>airlines · aircrafttypes<br/>destinations · flights")]
    C --> D[("BigQuery<br/>schiphol_raw")]
    C --> G[("Snowflake<br/>SCHIPHOL.RAW")]
    D --> E["dbt · target dev<br/>staging → marts"]
    G --> H["dbt · target snowflake<br/>staging → marts"]
    E --> F["Looker Studio"]
    H --> I["Power BI"]
```

1. **Extração**: uma DAG por recurso da API (`schiphol_airlines`, `schiphol_aircrafttypes`, `schiphol_destinations`, `schiphol_flights`). Cada uma obtém um token novo (expira em 30 min), pagina pelo header `Link` e grava no PostgreSQL.
2. **Carga em nuvem**: a DAG `schiphol_to_bigquery` copia as 4 tabelas para o dataset `schiphol_raw` do BigQuery (WRITE_TRUNCATE, com coluna `_loaded_at`) e, num ramo paralelo e independente, para o schema `SCHIPHOL.RAW` do Snowflake (`CREATE OR REPLACE` e `INSERT` em lotes, também com `_loaded_at`). Se um warehouse falhar, o outro segue.
3. **Transformação**: em cada ramo, `dbt build` roda staging e marts com testes, e `dbt source freshness` avisa se os dados envelheceram. É o mesmo projeto dbt; o que muda é o `--target` (`dev` para BigQuery, `snowflake` para Snowflake).
4. **Consumo**: o Looker Studio lê os marts do BigQuery e o Power BI (modo Import, role somente leitura) lê os marts do Snowflake. Detalhes em [`docs/POWERBI.md`](docs/POWERBI.md).

## Stack

| Camada | Tecnologia |
|---|---|
| Orquestração | Apache Airflow 3.1 (CeleryExecutor, Redis, Postgres) |
| Infra | Docker Compose |
| Extração | Python, `HttpOperator`, OAuth2 client credentials |
| Armazenamento | PostgreSQL (operacional), BigQuery e Snowflake (analítico) |
| Transformação | dbt Core 1.13 + dbt-bigquery 1.12 + dbt-snowflake 1.12 (venv próprio dentro da imagem, versões fixadas no Dockerfile) |
| BI | Looker Studio (BigQuery) e Power BI (Snowflake) |
| Autenticação | GCP: Application Default Credentials (sem chave de serviço no repositório). Snowflake: usuário de serviço com role mínima, senha só no `.env` |

## Estrutura

```
.
├── dags/
│   ├── schiphol/              # DAGs de extração e carga
│   │   ├── airlines.py · aircrafttypes.py · destinations.py · flights.py
│   │   ├── schiphol_to_bigquery.py   # carga BigQuery + Snowflake e dbt nos dois
│   │   ├── bigquery_help.py · snowflake_help.py
│   │   ├── utils/             # auth OAuth2 e paginação
│   │   └── sql/               # DDL e migrações das tabelas
│   └── dbt_schiphol/          # projeto dbt (staging, marts, testes, macros portáveis)
├── config/ · plugins/ · scripts/
├── docs/                      # prints, SNOWFLAKE.md (setup) e POWERBI.md (relatório e DAX)
├── Dockerfile                 # Airflow + venv do dbt (BigQuery e Snowflake)
├── docker-compose.yaml
├── docker-compose.override.yaml   # variáveis e credenciais só do worker
└── .env.example
```

## Como rodar

Pré-requisitos: Docker + Docker Compose, uma aplicação cadastrada no [Schiphol Developer Center](https://developer.schiphol.nl/), um projeto no Google Cloud com BigQuery habilitado e, opcionalmente, uma conta Snowflake.

```bash
# 1. variáveis
cp .env.example .env            # preencha GCP_PROJECT_ID, BQ_LOCATION, BQ_RAW_DATASET (e SNOWFLAKE_*, se usar)
                                # gere AIRFLOW_JWT_SECRET com: openssl rand -base64 32
sed -i "s/^AIRFLOW_UID=.*/AIRFLOW_UID=$(id -u)/" .env   # evita pastas com dono errado

# 2. credenciais do Google (ficam fora do Git)
mkdir -p secrets
gcloud auth application-default login
cp ~/.config/gcloud/application_default_credentials.json secrets/gcp-sa.json

# 3. subir o Airflow
docker compose up airflow-init
docker compose up -d --build    # UI em http://localhost:8080
```

Depois, na UI do Airflow (*Admin → Connections*), crie duas conexões do tipo HTTP:

| Connection id | Campos |
|---|---|
| `schiphol_conn` | Host `https://api.schiphol.nl` |
| `schiphol_auth` | Login = Client ID, Password = Client Secret, Extra = `{"token_url": "https://api.auth.schiphol.nl/oauth/token", "audience": "https://api.schiphol.nl/public"}` |

Para a carga no Snowflake, crie também a conexão `snowflake_default` (tipo Snowflake; Login, Password e Schema `RAW` nos campos padrão; Account, Warehouse, Database e Role em *Extra Fields*). O script de criação do banco, do warehouse e das roles está em [`docs/SNOWFLAKE.md`](docs/SNOWFLAKE.md).

Ative as DAGs e dispare `schiphol_airlines`, `schiphol_aircrafttypes` e `schiphol_destinations` uma vez; `schiphol_flights` e `schiphol_to_bigquery` rodam no agendamento.

## Agendamento

Os crons são interpretados no fuso `America/Sao_Paulo` (o `start_date` das DAGs é *timezone-aware*). Cadastros que mudam pouco rodam semanalmente; voos rodam várias vezes ao dia.

| DAG | Cron | Frequência |
|---|---|---|
| `schiphol_airlines` | `0 3 * * 0` | semanal, domingo 03:00 |
| `schiphol_aircrafttypes` | `10 3 * * 0` | semanal, domingo 03:10 |
| `schiphol_destinations` | `20 3 * * 0` | semanal, domingo 03:20 |
| `schiphol_flights` | `0 */4 * * *` | a cada 4 horas (00h, 04h, 08h, 12h, 16h, 20h) |
| `schiphol_to_bigquery` | `30 23 * * *` | diária, 23:30 (BigQuery e Snowflake, em ramos paralelos) |

## Modelagem (dbt)

```
schiphol_raw → staging (views) → marts (tabelas)
                                  ├── dim_airlines · dim_aircraft_types · dim_destinations
                                  ├── fct_flights          (um voo operado por linha, is_delayed = atraso > 15 min)
                                  ├── mart_airline_daily   (companhia × dia × direção)
                                  ├── mart_destination_daily (destino × dia × direção)
                                  └── mart_pipeline_status (data da última carga e cobertura)
```

Testes `unique`/`not_null` nas chaves, `relationships` (severidade `warn`) entre fato e dimensões, um teste de cobertura do cadastro de companhias e `source freshness` com alerta em 48 h. Detalhes em [`dags/dbt_schiphol/README.md`](dags/dbt_schiphol/README.md).

**Um projeto, dois warehouses.** As diferenças de SQL entre BigQuery e Snowflake ficam em macros com `adapter.dispatch` (`minutes_between`, `local_date`, `safe_ratio`) e nas macros multi-adapter do próprio dbt (`dbt.split_part`, `dbt.hash`, `dbt.concat`). O `schema` da fonte muda conforme `target.type` (`schiphol_raw` no BigQuery, `RAW` no Snowflake). Os modelos não têm um `if` de adapter.

## Resultados

`dbt build` rodado nos dois warehouses em 06/12/2026, sobre os dados carregados pelo pipeline, e DAG completa executada com sucesso em 07/12/2026:

- `dbt build`: **`PASS=34 WARN=2 ERROR=0 TOTAL=36`** (11 modelos e 25 testes) no BigQuery (31 s) e no Snowflake (12 s, tempo medido pelo dbt).
- **Conferência cruzada**: depois de uma execução que carregou os dois warehouses no mesmo instante, o total de voos, o % de atrasados e o atraso médio do `mart_airline_daily` são idênticos no BigQuery e no Snowflake.
- `fct_flights` guarda ~12 mil voos operados (28/11 a 07/12); `mart_airline_daily` tem ~1,5 mil linhas (companhia × dia × direção).
- Os 2 avisos (`warn`) são esperados e monitorados: voos de companhias que não existem em `dim_airlines` (cerca de 2% dos voos, com teste que falha abaixo de 95% de cobertura) e voos com tipo de aeronave sem cadastro. Estão no teste `relationships` com severidade `warn` de propósito, para sinalizar sem derrubar o pipeline.
- Codeshare: a API lista cada código compartilhado como um registro próprio, então só ~26% dos registros brutos são voos físicos. `fct_flights` mantém apenas os registros em que `flight_name = main_flight`.
- Dashboard no Looker Studio (BigQuery): [abrir o relatório](https://datastudio.google.com/s/kH-hqGZkHJ4).
- Dashboard no Power BI (Snowflake, modo Import): [abrir o relatório](https://app.powerbi.com/view?r=eyJrIjoiNDZiYjU3OTMtMzM2YS00NjVlLWFmYWYtYTY3ZjIxZGE3MzU5IiwidCI6ImJjYzhjOTE3LTllYWYtNDQ3Zi1iYjBlLTQ4ZDkyYzhjMTBmNyJ9); medidas DAX e passo a passo em [`docs/POWERBI.md`](docs/POWERBI.md).
- Todas as DAGs rodando no agendamento, com `schiphol_flights` a cada 4 horas.

| | |
|---|---|
| ![DAGs](docs/airflow-dags.png) | ![Execução com os dois warehouses](docs/airflow-run.png) |
| ![dbt build](docs/dbt-build.png) | ![Run de flights](docs/airflow-flights-run.png) |

![Dashboard no Power BI sobre os marts do Snowflake](docs/powerbi-dashboard.png)

## Decisões de projeto

- **Upsert só nos voos**: cadastros (companhias, aeronaves, destinos) usam `ON CONFLICT DO NOTHING`; voos usam upsert pelo `id` da API, porque o status do voo muda ao longo do dia.
- **Token por execução**: o JWT da Schiphol dura 30 minutos, então cada DAG pede um token novo numa task `get_token` antes de extrair. Nenhum segredo está no código: Client ID/Secret ficam numa Connection do Airflow.
- **dbt em venv separado**: evita conflito de dependências com o Airflow; a DAG chama o binário do venv, e o Dockerfile fixa as versões do dbt e dos dois adapters.
- **Ramos independentes por warehouse**: a carga e o dbt do Snowflake não dependem do BigQuery (e vice-versa). Cada `dbt` usa `--target-path` e `--log-path` próprios para os dois rodarem ao mesmo tempo sem colidir.
- **Imports pesados dentro das tasks**: os módulos de carga importam hooks e SDKs de nuvem só quando a task executa. Em VM modesta, o parse da DAG passou do timeout de importação (30 s) até eu mover os imports para dentro das funções.
- **Roles mínimas no Snowflake**: `SCHIPHOL_ETL` (Airflow e dbt) escreve; `SCHIPHOL_BI` (Power BI) só lê, com *future grants* nos schemas gerados pelo dbt. O usuário de serviço usa fuso UTC, para que os timestamps do RAW batam com os do BigQuery.
- **Sem chave de serviço**: a política da organização no GCP bloqueia chaves de service account, então o projeto usa ADC. O arquivo fica em `secrets/` e está no `.gitignore`.
- **Timeouts e retries explícitos**: `extra_options={"timeout": (10, 60)}` nas extrações e retries da API de execução do worker, para o pipeline sobreviver a oscilações de rede.
- **Fuso explícito**: sem `start_date` com timezone o Airflow interpreta o cron em UTC; as DAGs usam `America/Sao_Paulo` para que o horário da UI seja o horário real.

## Limitações e próximos passos

- A API devolve apenas os voos do dia em horário de Amsterdã, então o histórico só existe a partir de quando o pipeline começou a rodar. Um `scheduleDate` explícito na extração permitiria *backfill*.
- Algumas companhias (como cargueiras) não existem no cadastro da API e aparecem no mart com o código IATA no lugar do nome.
- Hoje o dbt roda dentro do Airflow. Um próximo passo é comparar com o dbt Cloud (jobs, docs hospedados e CI).
- Snowflake e Power BI rodaram em período de teste (trial). O relatório fica documentado no print e no `docs/POWERBI.md` (medidas DAX e layout); a atualização agendada no Power BI Service não foi configurada.
- A carga no Snowflake é completa (`CREATE OR REPLACE` + `INSERT` em lotes de 5 mil linhas), simples e suficiente para o volume atual. Para volumes maiores, o caminho é `COPY INTO` a partir de arquivos em stage.
- Sem CI/CD ainda: o próximo passo é um workflow no GitHub Actions rodando `dbt parse` e testes de DAG (`py_compile`) a cada PR.

## Aviso sobre dados

Os dados pertencem à Schiphol e seguem os termos de uso do Schiphol Developer Center. Este repositório contém só o código, nunca credenciais nem dados extraídos.

## Autor

**Rerisson Moura**: analista de dados sênior. [LinkedIn](https://www.linkedin.com/in/rerissonmoura) · [GitHub](https://github.com/Rerimoura) · [Portfólio](https://www.rerissonmoura.com.br/)