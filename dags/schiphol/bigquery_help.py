"""Carga das tabelas do PostgreSQL (schiphol_db) para o BigQuery (dataset raw).

Usa load jobs (WRITE_TRUNCATE), que funcionam no BigQuery sandbox: não depende de
streaming nem de DML. Cada execução substitui a tabela raw inteira.
"""
import logging
import os
from datetime import date, datetime, timezone
from decimal import Decimal

from airflow.exceptions import AirflowException

logger = logging.getLogger(__name__)

RAW_DATASET = os.getenv("BQ_RAW_DATASET", "schiphol_raw")
BQ_LOCATION = os.getenv("BQ_LOCATION", "US")

# Esquema explícito por tabela: (coluna, tipo BigQuery).
# Segue as tabelas criadas em sql/create_table_*.sql.
TABLE_SCHEMAS: dict[str, list[tuple[str, str]]] = {
    "flights": [
        ("id", "INT64"),
        ("aircrafttype_iata_main", "STRING"),
        ("aircrafttype_iata_sub", "STRING"),
        ("route", "STRING"),
        ("codeshares", "STRING"),
        ("flight_states", "STRING"),
        ("eu", "STRING"),
        ("visa", "BOOL"),
        ("flight_direction", "STRING"),
        ("flight_name", "STRING"),
        ("flight_number", "STRING"),
        ("gate", "STRING"),
        ("pier", "STRING"),
        ("is_operational_flight", "BOOL"),
        ("main_flight", "STRING"),
        ("prefix_iata", "STRING"),
        ("prefix_icao", "STRING"),
        ("airline_code", "STRING"),
        ("aircraft_registration", "STRING"),
        ("service_type", "STRING"),
        ("terminal", "STRING"),
        ("estimated_landing_time", "TIMESTAMP"),
        ("last_updated_at", "TIMESTAMP"),
        ("actual_landing_time", "TIMESTAMP"),
        ("schedule_datetime", "TIMESTAMP"),
        ("actual_off_block_time", "TIMESTAMP"),
        ("expected_time_boarding", "TIMESTAMP"),
        ("expected_time_gate_closing", "TIMESTAMP"),
        ("expected_time_gate_open", "TIMESTAMP"),
        ("expected_time_on_belt", "TIMESTAMP"),
        ("expected_security_filter", "STRING"),
        ("public_estimated_off_block_time", "TIMESTAMP"),
    ],
    "airlines": [
        ("id", "INT64"),
        ("iata", "STRING"),
        ("icao", "STRING"),
        ("nvls", "STRING"),
        ("name", "STRING"),
    ],
    "aircrafttypes": [
        ("id", "INT64"),
        ("iata_main", "STRING"),
        ("iata_sub", "STRING"),
        ("description", "STRING"),
    ],
    "destinations": [
        ("id", "INT64"),
        ("name", "STRING"),
        ("country", "STRING"),
        ("city", "STRING"),
        ("iata", "STRING"),
    ],
}


def _to_json_value(value):
    """Converte tipos do psycopg2 em valores serializáveis para o load job."""
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    return value


def load_table_to_bigquery(
    table: str,
    pg_conn_id: str = "schiphol_db",
    bq_conn_id: str = "google_cloud_default",
    **_context,
) -> int:
    """Copia `table` do PostgreSQL para `<projeto>.<RAW_DATASET>.<table>` no BigQuery."""
    from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from google.cloud import bigquery

    if table not in TABLE_SCHEMAS:
        raise AirflowException(f"Tabela desconhecida: {table}")

    schema = TABLE_SCHEMAS[table]
    columns = [name for name, _ in schema]

    pg_hook = PostgresHook(postgres_conn_id=pg_conn_id)
    records = pg_hook.get_records(f"SELECT {', '.join(columns)} FROM {table}")

    if not records:
        logger.warning("Tabela %s está vazia no PostgreSQL. Nada a carregar.", table)
        return 0

    loaded_at = datetime.now(timezone.utc).isoformat()
    rows = []
    for record in records:
        row = {col: _to_json_value(val) for col, val in zip(columns, record)}
        row["_loaded_at"] = loaded_at
        rows.append(row)

    bq_hook = BigQueryHook(gcp_conn_id=bq_conn_id, location=BQ_LOCATION)
    client: bigquery.Client = bq_hook.get_client()
    project = client.project

    dataset = bigquery.Dataset(f"{project}.{RAW_DATASET}")
    dataset.location = BQ_LOCATION
    client.create_dataset(dataset, exists_ok=True)

    table_id = f"{project}.{RAW_DATASET}.{table}"
    job_config = bigquery.LoadJobConfig(
        schema=[bigquery.SchemaField(name, bq_type) for name, bq_type in schema]
        + [bigquery.SchemaField("_loaded_at", "TIMESTAMP")],
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )

    job = client.load_table_from_json(
        rows, table_id, job_config=job_config, location=BQ_LOCATION
    )
    job.result()

    logger.info("Carregadas %s linhas em %s", len(rows), table_id)
    return len(rows)
