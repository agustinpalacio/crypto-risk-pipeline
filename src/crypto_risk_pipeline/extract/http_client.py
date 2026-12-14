"""Cliente HTTP compartido por todos los extractores."""

from typing import Any

import requests


def get_json(url: str, context: str, params: dict | None = None, timeout: int = 30) -> Any:
    """Hace un GET y devuelve el JSON. Si falla, lanza un error que dice qué se estaba pidiendo.

    `context` describe el pedido (por ejemplo "velas de BTCUSDT") para que el
    mensaje de error sea útil en los logs de Airflow.
    """
    try:
        response = requests.get(url, params=params, timeout=timeout)
        response.raise_for_status()
    except requests.RequestException as e:  # errores HTTP, timeouts y fallas de conexión
        raise RuntimeError(f"Falló la extracción de {context}: {e}") from e
    return response.json()
