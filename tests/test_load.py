"""Tests de la carga a raw: las partes que no necesitan conectarse a Redshift.

La carga real (borrar, insertar, contar) se prueba contra Redshift a mano.
"""

import pytest

from crypto_risk_pipeline.load import sql_crear_tabla, sql_insertar
from crypto_risk_pipeline.prepare.argentinadatos import MEP_ESQUEMA
from crypto_risk_pipeline.prepare.binance import EXCHANGE_INFO_ESQUEMA, KLINES_ESQUEMA

ESQUEMA = "2026_prueba"  # empieza con números, como el esquema real

# Cada fuente con las columnas que tiene su Parquet
FUENTES = {
    "binance_klines": KLINES_ESQUEMA,
    "binance_exchange_info": EXCHANGE_INFO_ESQUEMA,
    "argentinadatos_mep": MEP_ESQUEMA,
}


def columnas_del_create(sql: str) -> set[str]:
    """Saca los nombres de columna de un CREATE TABLE de sql/raw.

    En esos archivos cada columna va en su propia línea, con 4 espacios adelante.
    """
    return {
        linea.split()[0].strip('"').lower()
        for linea in sql.splitlines()
        if linea.startswith("    ")
    }


def test_sql_insertar_tiene_un_hueco_por_valor():
    sql = sql_insertar(ESQUEMA, "argentinadatos_mep", ["casa", "compra"], cantidad_filas=3)

    assert sql.count("%s") == 6  # 3 filas x 2 columnas
    assert sql.endswith("VALUES (%s, %s), (%s, %s), (%s, %s)")


def test_sql_insertar_nombra_las_columnas_en_minusculas_y_con_esquema_entre_comillas():
    sql = sql_insertar(ESQUEMA, "binance_exchange_info", ["symbol", "baseAsset"], cantidad_filas=1)

    assert sql.startswith('INSERT INTO "2026_prueba".raw_binance_exchange_info ("symbol", "baseasset")')


@pytest.mark.parametrize("fuente", FUENTES)
def test_sql_crear_tabla_pone_el_esquema_entre_comillas(fuente):
    sql = sql_crear_tabla(ESQUEMA, fuente)

    assert f'CREATE TABLE IF NOT EXISTS "2026_prueba".raw_{fuente} (' in sql
    assert "{schema}" not in sql


@pytest.mark.parametrize("fuente", FUENTES)
def test_la_tabla_raw_tiene_las_columnas_del_parquet_mas_las_que_completa_redshift(fuente):
    columnas_parquet = {columna.lower() for columna in FUENTES[fuente]}

    columnas_tabla = columnas_del_create(sql_crear_tabla(ESQUEMA, fuente))

    assert columnas_tabla == columnas_parquet | {"_raw_id", "_cargado_en"}
