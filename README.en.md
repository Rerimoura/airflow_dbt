# Schiphol Flights Pipeline

🇧🇷 [Portuguese version](README.md)

End-to-end data pipeline for Amsterdam Schiphol Airport flights: **OAuth2 API → Airflow → PostgreSQL → BigQuery and Snowflake → dbt → Looker Studio and Power BI**, all orchestrated by Airflow 3 on Docker.

Hands-on project from the *Data Engineering with Python* program (Asimov Academy), which I extended with the cloud layer (BigQuery and Snowflake), the analytics modeling (dbt, the same project running on both warehouses) and two dashboards built on the same marts. Portfolio: [rerissonmoura.com.br](https://www.rerissonmoura.com.br/)

> **At a glance:** pulls flight data from the Schiphol Public Flights API (OAuth2 client credentials), lands it in PostgreSQL, copies it to both BigQuery and Snowflake and models it with a single dbt project that runs on either warehouse (staging → marts, tests, source freshness). Orchestrated by Apache Airflow 3.1 (CeleryExecutor) on Docker Compose. Dashboards on the same marts in Looker Studio (BigQuery) and Power BI (Snowflake).

> Note: the deeper docs linked below (`docs/SNOWFLAKE.md`, `docs/POWERBI.md`, the dbt README) are written in Portuguese.

## Architecture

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

1. **Extraction**: one DAG per API resource (`schiphol_airlines`, `schiphol_aircrafttypes`, `schiphol_destinations`, `schiphol_flights`). Each one gets a fresh token (it expires in 30 min), paginates through the `Link` header and writes to PostgreSQL.
2. **Cloud load**: the `schiphol_to_bigquery` DAG copies the 4 tables to the BigQuery `schiphol_raw` dataset (WRITE_TRUNCATE, with a `_loaded_at` column) and, in a parallel and independent branch, to the Snowflake `SCHIPHOL.RAW` schema (`CREATE OR REPLACE` and batched `INSERT`, also with `_loaded_at`). If one warehouse fails, the other keeps going.
3. **Transformation**: in each branch, `dbt build` runs staging and marts with tests, and `dbt source freshness` warns if the data got stale. It is the same dbt project; only the `--target` changes (`dev` for BigQuery, `snowflake` for Snowflake).
4. **Consumption**: Looker Studio reads the BigQuery marts and Power BI (Import mode, read-only role) reads the Snowflake marts. Details in [`docs/POWERBI.md`](docs/POWERBI.md).

## Stack

| Layer | Technology |
|---|---|
| Orchestration | Apache Airflow 3.1 (CeleryExecutor, Redis, Postgres) |
| Infra | Docker Compose |
| Extraction | Python, `HttpOperator`, OAuth2 client credentials |
| Storage | PostgreSQL (operational), BigQuery and Snowflake (analytical) |
| Transformation | dbt Core 1.13 + dbt-bigquery 1.12 + dbt-snowflake 1.12 (dedicated venv inside the image, versions pinned in the Dockerfile) |
| BI | Looker Studio (BigQuery) and Power BI (Snowflake) |
| Authentication | GCP: Application Default Credentials (no service account key in the repository). Snowflake: service user with a minimal role, password only in `.env` |

## Structure

```
.
├── dags/
│   ├── schiphol/              # extraction and load DAGs
│   │   ├── airlines.py · aircrafttypes.py · destinations.py · flights.py
│   │   ├── schiphol_to_bigquery.py   # BigQuery + Snowflake load and dbt on both
│   │   ├── bigquery_help.py · snowflake_help.py
│   │   ├── utils/             # OAuth2 auth and pagination
│   │   └── sql/               # table DDL and migrations
│   └── dbt_schiphol/          # dbt project (staging, marts, tests, portable macros)
├── config/ · plugins/ · scripts/
├── docs/                      # screenshots, SNOWFLAKE.md (setup) and POWERBI.md (report and DAX)
├── Dockerfile                 # Airflow + dbt venv (BigQuery and Snowflake)
├── docker-compose.yaml
├── docker-compose.override.yaml   # worker-only variables and credentials
└── .env.example
```

## How to run

Prerequisites: Docker + Docker Compose, an application registered in the [Schiphol Developer Center](https://developer.schiphol.nl/), a Google Cloud project with BigQuery enabled and, optionally, a Snowflake account.

```bash
# 1. variables
cp .env.example .env            # fill in GCP_PROJECT_ID, BQ_LOCATION, BQ_RAW_DATASET (and SNOWFLAKE_*, if used)
                                # generate AIRFLOW_JWT_SECRET with: openssl rand -base64 32
sed -i "s/^AIRFLOW_UID=.*/AIRFLOW_UID=$(id -u)/" .env   # avoids folders with the wrong owner

# 2. Google credentials (kept out of Git)
mkdir -p secrets
gcloud auth application-default login
cp ~/.config/gcloud/application_default_credentials.json secrets/gcp-sa.json

# 3. start Airflow
docker compose up airflow-init
docker compose up -d --build    # UI at http://localhost:8080
```

Then, in the Airflow UI (*Admin → Connections*), create two HTTP connections:

| Connection id | Fields |
|---|---|
| `schiphol_conn` | Host `https://api.schiphol.nl` |
| `schiphol_auth` | Login = Client ID, Password = Client Secret, Extra = `{"token_url": "https://api.auth.schiphol.nl/oauth/token", "audience": "https://api.schiphol.nl/public"}` |

For the Snowflake load, also create the `snowflake_default` connection (type Snowflake; Login, Password and Schema `RAW` in the standard fields; Account, Warehouse, Database and Role in *Extra Fields*). The script that creates the database, warehouse and roles is in [`docs/SNOWFLAKE.md`](docs/SNOWFLAKE.md).

Enable the DAGs and trigger `schiphol_airlines`, `schiphol_aircrafttypes` and `schiphol_destinations` once; `schiphol_flights` and `schiphol_to_bigquery` run on their schedules.

## Scheduling

Crons are interpreted in the `America/Sao_Paulo` timezone (the DAGs' `start_date` is *timezone-aware*). Reference data that rarely changes runs weekly; flights run several times a day.

| DAG | Cron | Frequency |
|---|---|---|
| `schiphol_airlines` | `0 3 * * 0` | weekly, Sunday 03:00 |
| `schiphol_aircrafttypes` | `10 3 * * 0` | weekly, Sunday 03:10 |
| `schiphol_destinations` | `20 3 * * 0` | weekly, Sunday 03:20 |
| `schiphol_flights` | `0 */4 * * *` | every 4 hours (00h, 04h, 08h, 12h, 16h, 20h) |
| `schiphol_to_bigquery` | `30 23 * * *` | daily, 23:30 (BigQuery and Snowflake, in parallel branches) |

## Modeling (dbt)

```
schiphol_raw → staging (views) → marts (tables)
                                  ├── dim_airlines · dim_aircraft_types · dim_destinations
                                  ├── fct_flights          (one operated flight per row, is_delayed = delay > 15 min)
                                  ├── mart_airline_daily   (airline × day × direction)
                                  ├── mart_destination_daily (destination × day × direction)
                                  └── mart_pipeline_status (last load date and coverage)
```

`unique`/`not_null` tests on keys, `relationships` tests (severity `warn`) between the fact and the dimensions, a coverage test on the airline reference table and `source freshness` alerting at 48 h. Details in [`dags/dbt_schiphol/README.md`](dags/dbt_schiphol/README.md).

**One project, two warehouses.** The SQL differences between BigQuery and Snowflake live in macros with `adapter.dispatch` (`minutes_between`, `local_date`, `safe_ratio`) and in dbt's own multi-adapter macros (`dbt.split_part`, `dbt.hash`, `dbt.concat`). The source `schema` changes according to `target.type` (`schiphol_raw` on BigQuery, `RAW` on Snowflake). The models contain no adapter `if`.

## Results

`dbt build` run on both warehouses on Dec 6, 2026, over the data loaded by the pipeline, and a full DAG run completed successfully on Dec 7, 2026:

- `dbt build`: **`PASS=34 WARN=2 ERROR=0 TOTAL=36`** (11 models and 25 tests) on BigQuery (31 s) and on Snowflake (12 s, time measured by dbt).
- **Cross-check**: after a run that loaded both warehouses at the same moment, the total flights, the % delayed and the average delay in `mart_airline_daily` are identical on BigQuery and Snowflake.
- `fct_flights` holds ~12k operated flights (Nov 28 to Dec 7); `mart_airline_daily` has ~1.5k rows (airline × day × direction).
- The 2 warnings (`warn`) are expected and monitored: flights from airlines that do not exist in `dim_airlines` (about 2% of flights, with a test that fails below 95% coverage) and flights with an aircraft type missing from the reference table. They sit in the `relationships` test with severity `warn` on purpose, to signal without taking the pipeline down.
- Codeshare: the API lists each shared code as its own record, so only ~26% of the raw records are physical flights. `fct_flights` keeps only the records where `flight_name = main_flight`.
- Looker Studio dashboard (BigQuery): [open the report](https://datastudio.google.com/s/kH-hqGZkHJ4).
- Power BI dashboard (Snowflake, Import mode): [open the report](https://app.powerbi.com/view?r=eyJrIjoiNDZiYjU3OTMtMzM2YS00NjVlLWFmYWYtYTY3ZjIxZGE3MzU5IiwidCI6ImJjYzhjOTE3LTllYWYtNDQ3Zi1iYjBlLTQ4ZDkyYzhjMTBmNyJ9); DAX measures and step by step in [`docs/POWERBI.md`](docs/POWERBI.md).
- All DAGs running on schedule, with `schiphol_flights` every 4 hours.

| | |
|---|---|
| ![DAGs](docs/airflow-dags.png) | ![Run with both warehouses](docs/airflow-run.png) |
| ![dbt build](docs/dbt-build.png) | ![Flights run](docs/airflow-flights-run.png) |

![Power BI dashboard on the Snowflake marts](docs/powerbi-dashboard.png)

## Design decisions

- **Upsert on flights only**: reference data (airlines, aircraft, destinations) uses `ON CONFLICT DO NOTHING`; flights use an upsert on the API `id`, because a flight's status changes throughout the day.
- **Token per run**: the Schiphol JWT lasts 30 minutes, so each DAG asks for a fresh token in a `get_token` task before extracting. No secret is in the code: Client ID/Secret live in an Airflow Connection.
- **dbt in a separate venv**: avoids dependency conflicts with Airflow; the DAG calls the venv binary, and the Dockerfile pins the dbt and both adapter versions.
- **Independent branch per warehouse**: the Snowflake load and dbt do not depend on BigQuery (and vice versa). Each `dbt` uses its own `--target-path` and `--log-path` so both can run at the same time without colliding.
- **Heavy imports inside the tasks**: the load modules import cloud hooks and SDKs only when the task runs. On a modest VM, DAG parsing went past the import timeout (30 s) until I moved the imports inside the functions.
- **Minimal roles on Snowflake**: `SCHIPHOL_ETL` (Airflow and dbt) writes; `SCHIPHOL_BI` (Power BI) is read-only, with *future grants* on the schemas generated by dbt. The service user uses the UTC timezone, so RAW timestamps match BigQuery's.
- **No service account key**: the GCP organization policy blocks service account keys, so the project uses ADC. The file lives in `secrets/` and is in `.gitignore`.
- **Explicit timeouts and retries**: `extra_options={"timeout": (10, 60)}` on extractions and retries on the worker's execution API, so the pipeline survives network hiccups.
- **Explicit timezone**: without a timezone-aware `start_date`, Airflow interprets the cron in UTC; the DAGs use `America/Sao_Paulo` so the UI time is the real time.

## Limitations and next steps

- The API only returns the day's flights in Amsterdam time, so history only exists from when the pipeline started running. An explicit `scheduleDate` in the extraction would allow *backfill*.
- Some airlines (such as cargo carriers) are missing from the API reference data and show up in the mart with the IATA code instead of the name.
- Today dbt runs inside Airflow. A next step is comparing it with dbt Cloud (jobs, hosted docs and CI).
- Snowflake and Power BI ran on trial. The report is documented in the screenshot and in `docs/POWERBI.md` (DAX measures and layout); scheduled refresh in the Power BI Service was not configured.
- The Snowflake load is full (`CREATE OR REPLACE` + `INSERT` in batches of 5k rows), simple and enough for the current volume. For larger volumes, the path is `COPY INTO` from staged files.
- No CI/CD yet: the next step is a GitHub Actions workflow running `dbt parse` and DAG tests (`py_compile`) on every PR.

## Data notice

The data belongs to Schiphol and follows the terms of use of the Schiphol Developer Center. This repository contains only code, never credentials or extracted data.

## Author

**Rerisson Moura**: senior data analyst. [LinkedIn](https://www.linkedin.com/in/rerissonmoura) · [GitHub](https://github.com/Rerimoura) · [Portfolio](https://www.rerissonmoura.com.br/)
