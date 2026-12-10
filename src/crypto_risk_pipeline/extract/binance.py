"""Extracción desde la API de Binance: velas (klines) y ficha de instrumentos (exchangeInfo)."""

import logging
from datetime import datetime

from crypto_risk_pipeline.extract.http_client import get_json

logger = logging.getLogger(__name__)

BINANCE_KLINES_URL = "https://api.binance.com/api/v3/klines"
MAX_LIMIT = 1000  # máximo de velas que devuelve Binance por llamada

BINANCE_EXCHANGE_INFO_URL = "https://api.binance.com/api/v3/exchangeInfo"


def extract_klines(
    symbol: str, start: datetime, end: datetime, interval: str = "1h"
) -> list[list]:
    """Trae las velas de `symbol` entre `start` (incluido) y `end` (excluido).

    `start` y `end` tienen que venir con zona horaria UTC.
    Pagina de a MAX_LIMIT velas. Devuelve la respuesta de la API tal cual:
    una lista de velas, donde cada vela es una lista de 12 valores sin nombre.
    """
    logger.info("Extrayendo velas de %s entre %s y %s", symbol, start, end)

    # 1. Convertir las fechas a milisegundos (el formato de Binance)
    start_ms = int(start.timestamp() * 1000)  # este es el cursor
    end_ms = int(end.timestamp() * 1000) - 1  # -1 para excluir `end`
    rows: list[list] = []  # acá se van juntando todas las tandas
    calls = 0

    # 2. Pedir tandas hasta cubrir toda la ventana
    while start_ms <= end_ms:
        params = {
            "symbol": symbol,
            "interval": interval,
            "startTime": start_ms,
            "endTime": end_ms,
            "limit": MAX_LIMIT,
        }
        batch = get_json(BINANCE_KLINES_URL, f"velas de {symbol}", params=params)
        calls += 1

        if not batch:  # tanda vacía: no hay más datos
            break

        rows.extend(batch)  # sumar la tanda a lo acumulado
        start_ms = batch[-1][0] + 1  # mover el cursor: después de la última vela

        if len(batch) < MAX_LIMIT:  # tanda incompleta: era la última, no hace falta pedir otra
            break

    if not rows:
        logger.warning("%s no devolvió velas entre %s y %s", symbol, start, end)

    logger.info("%s: %d velas en %d llamadas", symbol, len(rows), calls)
    return rows


def extract_exchange_info() -> dict:
    """Trae la ficha actual de todos los símbolos de Binance.

    La API solo devuelve el estado de hoy (no tiene historia).
    Devuelve la respuesta de la API tal cual, como un diccionario:
    las fichas están en la clave "symbols".
    """
    logger.info("Extrayendo la ficha de instrumentos")
    return get_json(BINANCE_EXCHANGE_INFO_URL, "la ficha de instrumentos", timeout=60)
