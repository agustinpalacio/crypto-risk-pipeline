"""Tests del landing: rutas, escritura del Parquet y respaldo de la respuesta cruda.

`tmp_path` es una carpeta temporal que pytest crea para cada test y borra después:
así los tests escriben archivos sin tocar la carpeta data/ real.
"""

from datetime import date
from pathlib import Path

import pandas as pd

from crypto_risk_pipeline.landing import (
    escribir_parquet,
    guardar_respuesta_cruda,
    leer_respuesta_cruda,
    ruta_del_dia,
)
from crypto_risk_pipeline.prepare.argentinadatos import prepare_mep

FECHA_PROCESO = date(2026, 12, 9)
RESPUESTA_MEP = {"casa": "bolsa", "compra": 1654.6, "venta": 1674.4, "fecha": "2026-12-09"}


def test_ruta_del_dia_es_siempre_la_misma_para_la_misma_fuente_y_fecha():
    ruta = ruta_del_dia(Path("data/landing"), "argentinadatos_mep", FECHA_PROCESO)

    assert ruta == Path("data/landing/argentinadatos_mep/_fecha_proceso=2026-12-09")


def test_escribir_parquet_guarda_la_tabla_sin_cambios(tmp_path):
    df = prepare_mep(RESPUESTA_MEP, FECHA_PROCESO)

    ruta = escribir_parquet(df, tmp_path, "argentinadatos_mep", FECHA_PROCESO)
    leido = pd.read_parquet(ruta, dtype_backend="pyarrow")

    assert ruta.name == "data.parquet"
    pd.testing.assert_frame_equal(leido, df)  # mismos valores, columnas y tipos


def test_escribir_parquet_dos_veces_pisa_el_archivo(tmp_path):
    df_viejo = prepare_mep(RESPUESTA_MEP, FECHA_PROCESO)
    df_nuevo = prepare_mep({**RESPUESTA_MEP, "venta": 1700.0}, FECHA_PROCESO)

    escribir_parquet(df_viejo, tmp_path, "argentinadatos_mep", FECHA_PROCESO)
    ruta = escribir_parquet(df_nuevo, tmp_path, "argentinadatos_mep", FECHA_PROCESO)

    archivos = list(ruta.parent.iterdir())
    assert archivos == [ruta]  # sigue habiendo un solo archivo
    assert pd.read_parquet(ruta).iloc[0]["venta"] == 1700.0  # y tiene lo último


def test_respuesta_cruda_se_lee_igual_que_se_guardo(tmp_path):
    respuesta = {"timezone": "UTC", "symbols": [{"symbol": "ETHBTC", "filters": []}]}

    guardar_respuesta_cruda(respuesta, tmp_path, "binance_exchange_info", FECHA_PROCESO)
    leida = leer_respuesta_cruda(tmp_path, "binance_exchange_info", FECHA_PROCESO)

    assert leida == respuesta
