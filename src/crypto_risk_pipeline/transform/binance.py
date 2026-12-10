"""Preparación para raw de los datos de Binance: velas (klines) y ficha de instrumentos."""

import json
import logging
from datetime import date

import pandas as pd
import pyarrow as pa

from crypto_risk_pipeline.transform.schema import aplicar_esquema

logger = logging.getLogger(__name__)

# Orden de los valores de cada vela según la documentación de Binance (endpoint klines)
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

# Columnas de raw.binance_klines, con el tipo con el que vienen.
# Binance manda precios y volúmenes como texto para no perder decimales.
KLINES_ESQUEMA = {
    "symbol": pa.string(),
    "interval": pa.string(),
    "open_time": pa.int64(),
    "open": pa.string(),
    "high": pa.string(),
    "low": pa.string(),
    "close": pa.string(),
    "volume": pa.string(),
    "close_time": pa.int64(),
    "quote_volume": pa.string(),
    "trades": pa.int64(),
    "taker_buy_base_volume": pa.string(),
    "taker_buy_quote_volume": pa.string(),
    "ignore": pa.string(),
    "_fecha_proceso": pa.date32(),
}

# Columnas de raw.binance_exchange_info: la ficha entera va como JSON
EXCHANGE_INFO_ESQUEMA = {
    "symbol": pa.string(),
    "ficha_json": pa.string(),
    "_fecha_proceso": pa.date32(),
}


def transform_klines(
    velas: list[list], symbol: str, interval: str, fecha_proceso: date
) -> pd.DataFrame:
    """Arma la tabla de velas de un par lista para raw, con tipos fijos.

    Les pone nombre a los 12 valores de cada vela y agrega el contexto de la
    llamada (`symbol`, `interval`, `_fecha_proceso`). No cambia ningún valor.
    Control de esquema estricto: si una vela no tiene exactamente 12 valores,
    lanza un error. Sin velas, devuelve una tabla vacía con todas las columnas.
    """
    for posicion, vela in enumerate(velas):
        if len(vela) != len(KLINE_COLUMNS):
            raise ValueError(
                f"La vela {posicion} de {symbol} tiene {len(vela)} valores; "
                f"se esperaban {len(KLINE_COLUMNS)}."
            )

    df = pd.DataFrame(velas, columns=KLINE_COLUMNS)
    df["symbol"] = symbol
    df["interval"] = interval
    df["_fecha_proceso"] = fecha_proceso
    return aplicar_esquema(df, KLINES_ESQUEMA)


def transform_exchange_info(respuesta: dict, fecha_proceso: date) -> pd.DataFrame:
    """Arma la tabla de la ficha de instrumentos lista para raw: una fila por símbolo.

    Cada ficha se guarda entera como texto JSON, para que la carga no se rompa
    si Binance agrega o cambia campos (la API no guarda historia).
    Control de esquema flexible: solo exige la clave "symbols" y que cada
    ficha tenga "symbol".
    """
    if "symbols" not in respuesta:
        raise ValueError('La respuesta de exchangeInfo no tiene la clave "symbols".')

    filas = []
    for posicion, ficha in enumerate(respuesta["symbols"]):
        if "symbol" not in ficha:
            raise ValueError(f'La ficha {posicion} de exchangeInfo no tiene "symbol".')
        filas.append({"symbol": ficha["symbol"], "ficha_json": json.dumps(ficha)})

    df = pd.DataFrame(filas, columns=["symbol", "ficha_json"])
    df["_fecha_proceso"] = fecha_proceso
    logger.info("Ficha de instrumentos: %d símbolos", len(df))
    return aplicar_esquema(df, EXCHANGE_INFO_ESQUEMA)
