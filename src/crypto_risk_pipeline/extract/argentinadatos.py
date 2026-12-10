"""Extracción desde la API de ArgentinaDatos: cotización del dólar MEP."""

import logging
from datetime import date

from crypto_risk_pipeline.extract.http_client import get_json

logger = logging.getLogger(__name__)

ARGENTINADATOS_MEP_URL = (
    "https://api.argentinadatos.com/v1/cotizaciones/dolares/bolsa/{year}/{month:02d}/{day:02d}"
)


def extract_mep(fecha: date) -> dict:
    """Trae la cotización del dólar MEP (casa "bolsa") de un día.

    Devuelve la respuesta de la API tal cual, como un diccionario
    (casa, compra, venta, fecha).
    Si la API no tiene el dato (por ejemplo, una fecha futura), responde 404
    y la función lanza un error.
    """
    logger.info("Extrayendo el dólar MEP del %s", fecha)
    url = ARGENTINADATOS_MEP_URL.format(year=fecha.year, month=fecha.month, day=fecha.day)
    return get_json(url, f"el dólar MEP del {fecha}")
