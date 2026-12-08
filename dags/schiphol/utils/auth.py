"""Autenticação OAuth 2.0 (Client Credentials) da API pública da Schiphol.

A API passou a exigir um token JWT (Bearer) no lugar dos headers
app_id / app_key / ResourceVersion. O token expira em 30 minutos, por isso
cada DAG obtém um token novo na task `get_token`, antes do `extract`.

Connection necessária no Airflow: `schiphol_auth` (tipo HTTP)
    Login:    Client ID da aplicação
    Password: Client Secret da aplicação
    Extra:    {"token_url": "https://api.auth.schiphol.nl/oauth/token",
               "audience": "https://api.schiphol.nl/public"}
"""
import logging

import requests
from airflow.exceptions import AirflowException
from airflow.sdk import BaseHook

logger = logging.getLogger(__name__)

AUTH_CONN_ID = "schiphol_auth"

DEFAULT_TOKEN_URL = "https://api.auth.schiphol.nl/oauth/token"
DEFAULT_AUDIENCE = "https://api.schiphol.nl/public"

# Headers do HttpOperator (campo `headers` é templated). O token vem do XCom
# da task `get_token`.
SCHIPHOL_HEADERS = {
    "Accept": "application/json",
    "Authorization": "Bearer {{ ti.xcom_pull(task_ids='get_token') }}",
}


def get_schiphol_token(conn_id: str = AUTH_CONN_ID) -> str:
    conn = BaseHook.get_connection(conn_id)
    extra = conn.extra_dejson

    response = requests.post(
        extra.get("token_url", DEFAULT_TOKEN_URL),
        data={
            "grant_type": "client_credentials",
            "client_id": conn.login,
            "client_secret": conn.password,
            "audience": extra.get("audience", DEFAULT_AUDIENCE),
        },
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        timeout=30,
    )

    if not response.ok:
        raise AirflowException(
            f"Falha ao obter token da Schiphol: {response.status_code} {response.text}"
        )

    token = response.json().get("access_token")
    if not token:
        raise AirflowException("Resposta do token não trouxe 'access_token'.")

    logger.info("Token da Schiphol obtido com sucesso.")
    return token
