import logging
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

# mapeamento dos tipos usados no TABLE_SCHEMAS (BigQuery) para Snowflake
TYPE_MAP = {
    "STRING": "VARCHAR", "INTEGER": "NUMBER", "INT64": "NUMBER",
    "FLOAT": "FLOAT", "FLOAT64": "FLOAT", "NUMERIC": "NUMBER(38,9)",
    "BOOLEAN": "BOOLEAN", "BOOL": "BOOLEAN",
    "TIMESTAMP": "TIMESTAMP_TZ", "DATETIME": "TIMESTAMP_NTZ", "DATE": "DATE",
}
CHUNK = 5000


def load_table_to_snowflake(table: str, pg_conn_id: str = "schiphol_db",
                            sf_conn_id: str = "snowflake_default", **_context) -> int:
    """Copia `table` do PostgreSQL para SCHIPHOL.RAW.<table> (carga completa)."""
    from airflow.exceptions import AirflowException
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
    from bigquery_help import TABLE_SCHEMAS, _to_json_value

    if table not in TABLE_SCHEMAS:
        raise AirflowException(f"Tabela desconhecida: {table}")
    schema = TABLE_SCHEMAS[table]
    cols = [name for name, _ in schema]

    records = PostgresHook(postgres_conn_id=pg_conn_id).get_records(
        f"SELECT {', '.join(cols)} FROM {table}")
    if not records:
        logger.warning("Tabela %s vazia no PostgreSQL.", table)
        return 0

    loaded_at = datetime.now(timezone.utc).isoformat()
    rows = [[_to_json_value(v) for v in rec] + [loaded_at] for rec in records]

    ddl = ", ".join(f"{n} {TYPE_MAP.get(str(t).upper(), 'VARCHAR')}" for n, t in schema)
    insert = (f"INSERT INTO RAW.{table} ({', '.join(cols)}, _LOADED_AT) "
              f"VALUES ({', '.join(['%s'] * (len(cols) + 1))})")

    conn = SnowflakeHook(snowflake_conn_id=sf_conn_id).get_conn()
    try:
        cur = conn.cursor()
        cur.execute(f"CREATE OR REPLACE TABLE RAW.{table} ({ddl}, _LOADED_AT TIMESTAMP_TZ)")
        for i in range(0, len(rows), CHUNK):
            cur.executemany(insert, rows[i:i + CHUNK])
    finally:
        conn.close()
    logger.info("%s: %s linhas carregadas no Snowflake", table, len(rows))
    return len(rows)