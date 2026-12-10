"""Tests de la preparación para raw de los datos de Binance."""

import json
from datetime import date

import pytest

from crypto_risk_pipeline.transform.binance import transform_exchange_info, transform_klines

FECHA_PROCESO = date(2026, 12, 9)

# Una vela con el formato de Binance: 12 valores sin nombre, precios como texto
VELA = [
    1733788800000, "67000.12", "67500.00", "66800.50", "67200.30", "12.5",
    1733792399999, "840000.1", 1500, "6.1", "410000.2", "0",
]


def test_transform_klines_pone_nombres_y_contexto_sin_cambiar_valores():
    df = transform_klines([VELA], "BTCUSDT", "1h", FECHA_PROCESO)

    assert len(df) == 1
    fila = df.iloc[0]
    assert fila["symbol"] == "BTCUSDT"
    assert fila["interval"] == "1h"
    assert fila["open_time"] == 1733788800000
    assert fila["close"] == "67200.30"  # sigue siendo texto, como lo manda Binance
    assert fila["trades"] == 1500
    assert fila["_fecha_proceso"] == FECHA_PROCESO


def test_transform_klines_sin_velas_devuelve_tabla_vacia_con_el_mismo_esquema():
    df_vacia = transform_klines([], "BTCUSDT", "1h", FECHA_PROCESO)
    df_llena = transform_klines([VELA], "BTCUSDT", "1h", FECHA_PROCESO)

    assert len(df_vacia) == 0
    assert list(df_vacia.columns) == list(df_llena.columns)
    assert df_vacia.dtypes.equals(df_llena.dtypes)


def test_transform_klines_falla_si_una_vela_no_tiene_12_valores():
    vela_incompleta = VELA[:11]

    with pytest.raises(ValueError, match="tiene 11 valores"):
        transform_klines([vela_incompleta], "BTCUSDT", "1h", FECHA_PROCESO)


def test_transform_exchange_info_guarda_la_ficha_entera_como_json():
    ficha = {
        "symbol": "ETHBTC",
        "status": "TRADING",
        "filters": [{"filterType": "PRICE_FILTER", "tickSize": "0.00001"}],
    }
    respuesta = {"timezone": "UTC", "symbols": [ficha]}

    df = transform_exchange_info(respuesta, FECHA_PROCESO)

    assert len(df) == 1
    assert df.iloc[0]["symbol"] == "ETHBTC"
    assert json.loads(df.iloc[0]["ficha_json"]) == ficha  # al leerla de vuelta, es idéntica


def test_transform_exchange_info_falla_si_una_ficha_no_tiene_symbol():
    respuesta = {"symbols": [{"status": "TRADING"}]}

    with pytest.raises(ValueError, match="no tiene \"symbol\""):
        transform_exchange_info(respuesta, FECHA_PROCESO)
