"""Extracción de datos crudos desde las APIs (Binance y ArgentinaDatos)."""

import logging
from datetime import date, datetime
from typing import Any

import pandas as pd
import requests

logger = logging.getLogger(__name__)

BINANCE_KLINES_URL = "https://api.binance.com/api/v3/klines"
MAX_LIMIT = 1000  # máximo de velas que devuelve Binance por llamada

# Orden de los campos según la documentación de Binance (endpoint klines)
KLINE_COLUMNS = [
    "open_time",               # 0: hora de apertura (ms)
    "open",                    # 1: precio de apertura
    "high",                    # 2: precio máximo
    "low",                     # 3: precio mínimo
    "close",                   # 4: precio de cierre
    "volume",                  # 5: volumen en la moneda base (BTC)
    "close_time",              # 6: hora de cierre (ms)
    "quote_volume",            # 7: volumen en la moneda cotizada (USDT)
    "trades",                  # 8: cantidad de operaciones
    "taker_buy_base_volume",   # 9: volumen comprado agresivamente (BTC)
    "taker_buy_quote_volume",  # 10: lo mismo, en USDT
    "ignore",                  # 11: sin uso según la documentación
]

BINANCE_EXCHANGE_INFO_URL = "https://api.binance.com/api/v3/exchangeInfo"

# Campos de la ficha que guardamos (el resto son flags técnicos de trading)
INSTRUMENT_FIELDS = [
    "symbol",
    "status",
    "baseAsset",
    "quoteAsset",
    "isSpotTradingAllowed",
    "isMarginTradingAllowed",
    "filters",  # anidado: se aplana en transform
]

ARGENTINADATOS_MEP_URL = (
    "https://api.argentinadatos.com/v1/cotizaciones/dolares/bolsa/{year}/{month:02d}/{day:02d}"
)


def _get_json(url: str, context: str, params: dict | None = None, timeout: int = 30) -> Any:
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


def extract_klines(
    symbol: str, start: datetime, end: datetime, interval: str = "1h"
) -> pd.DataFrame:
    """Trae las velas de `symbol` entre `start` (incluido) y `end` (excluido).

    `start` y `end` tienen que venir con zona horaria UTC.
    Pagina de a MAX_LIMIT velas. Devuelve los datos crudos, sin convertir tipos.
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
        batch = _get_json(BINANCE_KLINES_URL, f"velas de {symbol}", params=params)
        calls += 1

        if not batch:  # tanda vacía: no hay más datos
            break

        rows.extend(batch)  # sumar la tanda a lo acumulado
        start_ms = batch[-1][0] + 1  # mover el cursor: después de la última vela

        if len(batch) < MAX_LIMIT:  # tanda incompleta: era la última, no hace falta pedir otra
            break

    if not rows:
        logger.warning("%s no devolvió velas entre %s y %s", symbol, start, end)

    # 3. Armar la tabla
    df = pd.DataFrame(rows, columns=KLINE_COLUMNS).drop(columns="ignore")
    df.insert(0, "symbol", symbol)
    logger.info("%s: %d velas en %d llamadas", symbol, len(df), calls)
    return df


def extract_exchange_info(snapshot_date: date) -> pd.DataFrame:
    """Trae la ficha actual de todos los símbolos de Binance.

    La API solo devuelve el estado de hoy (no tiene historia):
    `snapshot_date` indica de qué día es la foto.
    Devuelve `filters` crudo, sin aplanar.
    """
    logger.info("Extrayendo la ficha de instrumentos (foto del %s)", snapshot_date)
    data = _get_json(BINANCE_EXCHANGE_INFO_URL, "la ficha de instrumentos", timeout=60)
    symbols = data["symbols"]  # entrar a la clave donde están las fichas

    df = pd.DataFrame(symbols)[INSTRUMENT_FIELDS]  # quedarnos solo con los campos elegidos
    df.insert(0, "snapshot_date", snapshot_date)
    logger.info("Ficha de instrumentos: %d símbolos", len(df))
    return df


def extract_mep(fecha: date) -> pd.DataFrame:
    """Trae la cotización del dólar MEP (casa "bolsa") de un día.

    Si la API no tiene el dato (por ejemplo, una fecha futura), responde 404
    y la función lanza un error.
    """
    logger.info("Extrayendo el dólar MEP del %s", fecha)
    url = ARGENTINADATOS_MEP_URL.format(year=fecha.year, month=fecha.month, day=fecha.day)
    data = _get_json(url, f"el dólar MEP del {fecha}")
    return pd.DataFrame([data])  # un diccionario = una fila
