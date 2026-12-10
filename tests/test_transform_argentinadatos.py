"""Tests de la preparación para raw del dólar MEP."""

from datetime import date

import pytest

from crypto_risk_pipeline.transform.argentinadatos import transform_mep

FECHA_PROCESO = date(2026, 12, 9)

# Respuesta real de la API (09/12/2026)
RESPUESTA_MEP = {"casa": "bolsa", "compra": 1654.6, "venta": 1674.4, "fecha": "2026-12-09"}


def test_transform_mep_arma_una_fila_sin_cambiar_valores():
    df = transform_mep(RESPUESTA_MEP, FECHA_PROCESO)

    assert len(df) == 1
    assert list(df.columns) == ["casa", "compra", "venta", "fecha", "_fecha_proceso"]
    fila = df.iloc[0]
    assert fila["casa"] == "bolsa"
    assert fila["compra"] == 1654.6
    assert fila["venta"] == 1674.4
    assert fila["fecha"] == "2026-12-09"
    assert fila["_fecha_proceso"] == FECHA_PROCESO


def test_transform_mep_tipos_fijos_aunque_el_precio_venga_entero():
    respuesta_con_enteros = {**RESPUESTA_MEP, "compra": 1655, "venta": 1675}

    df_decimales = transform_mep(RESPUESTA_MEP, FECHA_PROCESO)
    df_enteros = transform_mep(respuesta_con_enteros, FECHA_PROCESO)

    assert df_enteros.dtypes.equals(df_decimales.dtypes)


def test_transform_mep_falla_si_la_api_cambia_un_campo():
    respuesta_cambiada = {"casa": "bolsa", "compra": 1654.6, "precio_venta": 1674.4, "fecha": "2026-12-09"}

    with pytest.raises(ValueError, match="precio_venta"):
        transform_mep(respuesta_cambiada, FECHA_PROCESO)
