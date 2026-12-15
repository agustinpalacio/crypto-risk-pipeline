"""Tests de la preparación para raw de los datos de Binance."""

from datetime import date

import pandas as pd
import pytest

from crypto_risk_pipeline.prepare.binance import prepare_exchange_info, prepare_klines

FECHA_PROCESO = date(2026, 12, 9)
SERVER_TIME = 1797033600000  # serverTime de ejemplo (ms)

# Una ficha con el formato de Binance (recortada): campos simples, filters y una lista que no se carga
FICHA = {
    "symbol": "ETHBTC",
    "status": "TRADING",
    "baseAsset": "ETH",
    "quoteAsset": "BTC",
    "isSpotTradingAllowed": True,
    "isMarginTradingAllowed": True,
    "filters": [
        {"filterType": "PRICE_FILTER", "minPrice": "0.00001000", "tickSize": "0.00001000"},
        {"filterType": "LOT_SIZE", "minQty": "0.00100000", "stepSize": "0.00100000"},
        {"filterType": "NOTIONAL", "minNotional": "0.00010000", "applyMinToMarket": True},
    ],
    "permissionSets": [["SPOT", "MARGIN", "TRD_GRP_004"]],
}

# Una vela con el formato de Binance: 12 valores sin nombre, precios como texto
VELA = [
    1733788800000, "67000.12", "67500.00", "66800.50", "67200.30", "12.5",
    1733792399999, "840000.1", 1500, "6.1", "410000.2", "0",
]


def test_prepare_klines_pone_nombres_y_contexto_sin_cambiar_valores():
    df = prepare_klines([VELA], "BTCUSDT", "1h", FECHA_PROCESO)

    assert len(df) == 1
    fila = df.iloc[0]
    assert fila["symbol"] == "BTCUSDT"
    assert fila["interval"] == "1h"
    assert fila["open_time"] == 1733788800000
    assert fila["close"] == "67200.30"  # sigue siendo texto, como lo manda Binance
    assert fila["trades"] == 1500
    assert fila["_fecha_proceso"] == FECHA_PROCESO


def test_prepare_klines_sin_velas_devuelve_tabla_vacia_con_el_mismo_esquema():
    df_vacia = prepare_klines([], "BTCUSDT", "1h", FECHA_PROCESO)
    df_llena = prepare_klines([VELA], "BTCUSDT", "1h", FECHA_PROCESO)

    assert len(df_vacia) == 0
    assert list(df_vacia.columns) == list(df_llena.columns)
    assert df_vacia.dtypes.equals(df_llena.dtypes)


def test_prepare_klines_falla_si_una_vela_no_tiene_12_valores():
    vela_incompleta = VELA[:11]

    with pytest.raises(ValueError, match="tiene 11 valores"):
        prepare_klines([vela_incompleta], "BTCUSDT", "1h", FECHA_PROCESO)


def test_prepare_exchange_info_aplana_campos_y_filtros_sin_cambiar_valores():
    respuesta = {"serverTime": SERVER_TIME, "symbols": [FICHA]}

    df = prepare_exchange_info(respuesta, FECHA_PROCESO)

    assert len(df) == 1
    assert list(df.columns) == [
        "symbol", "status", "baseAsset", "quoteAsset",
        "isSpotTradingAllowed", "isMarginTradingAllowed",
        "tickSize", "stepSize", "minNotional", "serverTime", "_fecha_proceso",
    ]  # las listas como permissionSets no se cargan
    fila = df.iloc[0]
    assert fila["symbol"] == "ETHBTC"
    assert fila["isSpotTradingAllowed"]
    assert fila["tickSize"] == "0.00001000"  # texto, como viene
    assert fila["stepSize"] == "0.00100000"
    assert fila["minNotional"] == "0.00010000"
    assert fila["serverTime"] == SERVER_TIME
    assert fila["_fecha_proceso"] == FECHA_PROCESO


def test_prepare_exchange_info_usa_min_notional_viejo_y_deja_vacio_lo_que_falta():
    ficha_vieja = {**FICHA, "symbol": "LTCBTC", "filters": [
        {"filterType": "MIN_NOTIONAL", "minNotional": "0.00020000"},
    ]}
    respuesta = {"serverTime": SERVER_TIME, "symbols": [ficha_vieja]}

    fila = prepare_exchange_info(respuesta, FECHA_PROCESO).iloc[0]

    assert fila["minNotional"] == "0.00020000"  # lo toma del filtro MIN_NOTIONAL
    assert pd.isna(fila["tickSize"])  # no tiene PRICE_FILTER: queda vacío
    assert pd.isna(fila["stepSize"])


def test_prepare_exchange_info_falla_si_a_una_ficha_le_falta_un_campo_obligatorio():
    ficha_incompleta = {campo: valor for campo, valor in FICHA.items() if campo != "baseAsset"}
    respuesta = {"serverTime": SERVER_TIME, "symbols": [ficha_incompleta]}

    with pytest.raises(ValueError, match="baseAsset"):
        prepare_exchange_info(respuesta, FECHA_PROCESO)
