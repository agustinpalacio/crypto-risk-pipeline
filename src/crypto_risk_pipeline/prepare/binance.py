"""Preparación para raw de los datos de Binance: velas (klines) y ficha de instrumentos."""

import logging
from datetime import date

import pandas as pd
import pyarrow as pa

from crypto_risk_pipeline.prepare.schema import aplicar_esquema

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

# Campos simples de cada ficha que se cargan, con el nombre y el tipo con que vienen.
# Son obligatorios: si falta uno, la preparación frena (respuesta.json protege el dato).
FICHA_CAMPOS = {
    "symbol": pa.string(),
    "status": pa.string(),
    "baseAsset": pa.string(),
    "quoteAsset": pa.string(),
    "isSpotTradingAllowed": pa.bool_(),
    "isMarginTradingAllowed": pa.bool_(),
}

# Valores que salen de la lista `filters`: en qué tipo de filtro buscar cada uno
# (el primero que aparezca). Si un símbolo no tiene ese filtro, queda vacío (null).
FICHA_FILTROS = {
    "tickSize": ["PRICE_FILTER"],
    "stepSize": ["LOT_SIZE"],
    "minNotional": ["NOTIONAL", "MIN_NOTIONAL"],
}

# Columnas de raw.binance_exchange_info
EXCHANGE_INFO_ESQUEMA = {
    **FICHA_CAMPOS,
    "tickSize": pa.string(),     # texto, como viene
    "stepSize": pa.string(),
    "minNotional": pa.string(),
    "serverTime": pa.int64(),    # hora del servidor de Binance al responder (ms): cuándo se sacó la foto
    "_fecha_proceso": pa.date32(),
}


def prepare_klines(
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


def _buscar_en_filtros(filtros: list[dict], tipos: list[str], clave: str) -> str | None:
    """Devuelve `clave` del primer filtro cuyo filterType esté en `tipos`, o None si no hay."""
    for tipo in tipos:
        for filtro in filtros:
            if filtro.get("filterType") == tipo:
                return filtro.get(clave)
    return None


def prepare_exchange_info(respuesta: dict, fecha_proceso: date) -> pd.DataFrame:
    """Arma la tabla de la ficha de instrumentos lista para raw: una fila por símbolo.

    Toma los campos simples de FICHA_CAMPOS y los valores de `filters` de
    FICHA_FILTROS, con los nombres de la API y sin cambiar ningún valor.
    El resto de la ficha no se carga: queda en respuesta.json.
    Frena si la respuesta no tiene "serverTime" o "symbols", o si a una ficha
    le falta un campo obligatorio. Un filtro faltante queda vacío (null).
    """
    for clave in ("serverTime", "symbols"):
        if clave not in respuesta:
            raise ValueError(f'La respuesta de exchangeInfo no tiene la clave "{clave}".')

    filas = []
    for posicion, ficha in enumerate(respuesta["symbols"]):
        faltan = [campo for campo in FICHA_CAMPOS if campo not in ficha]
        if faltan:
            raise ValueError(
                f"A la ficha {posicion} ({ficha.get('symbol', 'sin symbol')}) le faltan: {faltan}."
            )

        fila = {campo: ficha[campo] for campo in FICHA_CAMPOS}
        filtros = ficha.get("filters", [])
        for columna, tipos in FICHA_FILTROS.items():
            fila[columna] = _buscar_en_filtros(filtros, tipos, columna)
        filas.append(fila)

    df = pd.DataFrame(filas, columns=[*FICHA_CAMPOS, *FICHA_FILTROS])
    df["serverTime"] = respuesta["serverTime"]
    df["_fecha_proceso"] = fecha_proceso
    logger.info("Ficha de instrumentos: %d símbolos", len(df))
    return aplicar_esquema(df, EXCHANGE_INFO_ESQUEMA)
