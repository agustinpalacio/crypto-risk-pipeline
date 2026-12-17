"""Carga a raw: lleva el Parquet del día a su tabla raw en Redshift.

Es igual para todas las fuentes: la fuente es un parámetro, no código distinto.
"""

import logging
import os
from datetime import date
from pathlib import Path

import pyarrow.parquet as pq
import redshift_connector

from crypto_risk_pipeline.landing import ARCHIVO_PARQUET, ruta_del_dia

logger = logging.getLogger(__name__)

# Filas por INSERT. Redshift no acepta consultas de más de 16 MB, y cada valor
# viaja como un parámetro aparte (el máximo es 32.767 por consulta):
# 1.000 filas x 15 columnas = 15.000 parámetros.
TAMANO_LOTE = 1000

# Carpeta con un CREATE TABLE por tabla raw: <repo>/sql/raw
# (este archivo está en <repo>/src/crypto_risk_pipeline/, dos carpetas más abajo)
CARPETA_SQL_RAW = Path(__file__).resolve().parents[2] / "sql" / "raw"


def conectar() -> redshift_connector.Connection:
    """Abre una conexión a Redshift con los datos de las variables de entorno.

    Si falta una variable, os.environ lanza un error con su nombre.
    La conexión no confirma sola: los cambios valen recién con commit().
    """
    return redshift_connector.connect(
        host=os.environ["REDSHIFT_HOST"],
        port=int(os.environ["REDSHIFT_PORT"]),
        database=os.environ["REDSHIFT_DB"],
        user=os.environ["REDSHIFT_USER"],
        password=os.environ["REDSHIFT_PASSWORD"],
    )


def tabla_raw(fuente: str) -> str:
    """Nombre de la tabla raw de una fuente: raw_<fuente>."""
    return f"raw_{fuente}"


def sql_crear_tabla(esquema: str, fuente: str) -> str:
    """Devuelve el CREATE TABLE de la fuente, con el nombre del esquema puesto.

    Lee sql/raw/raw_<fuente>.sql y reemplaza {schema} por `esquema`.
    Si el archivo no existe, lanza un error con la ruta que buscó.
    """
    plantilla = (CARPETA_SQL_RAW / f"{tabla_raw(fuente)}.sql").read_text(encoding="utf-8")
    return plantilla.format(schema=esquema)


def sql_insertar(esquema: str, fuente: str, columnas: list[str], cantidad_filas: int) -> str:
    """Devuelve un INSERT de varias filas, con un %s por cada valor.

    Nombra las columnas: así Redshift completa solo _raw_id y _cargado_en. Los nombres van
    en minúsculas y entre comillas, igual que como los guardó Redshift.
    """
    nombres = ", ".join(f'"{columna.lower()}"' for columna in columnas)
    una_fila = "(" + ", ".join(["%s"] * len(columnas)) + ")"
    todas_las_filas = ", ".join([una_fila] * cantidad_filas)
    return f'INSERT INTO "{esquema}".{tabla_raw(fuente)} ({nombres}) VALUES {todas_las_filas}'


def crear_tabla_raw(fuente: str) -> None:
    """Crea la tabla raw de la fuente, vacía, si todavía no existe.

    Hace falta en un Redshift nuevo: dbt lee las tres tablas raw, aunque algún día
    una fuente no traiga datos.
    """
    with conectar() as conexion, conexion.cursor() as cursor:
        cursor.execute(sql_crear_tabla(os.environ["REDSHIFT_SCHEMA"], fuente))
        conexion.commit()
    logger.info("%s: tabla lista", tabla_raw(fuente))


def cargar_raw(base: Path, fuente: str, fecha_proceso: date) -> int:
    """Carga el Parquet del día a la tabla raw de la fuente y devuelve las filas cargadas.

    Todo pasa en una sola transacción: crea la tabla si no existe, borra las
    filas de `fecha_proceso`, inserta las del Parquet en lotes y cuenta. Si el
    conteo no coincide con el Parquet, lanza un error. Ante cualquier error la
    conexión se cierra sin commit y Redshift deshace todo: raw nunca queda a medias.
    """
    esquema = os.environ["REDSHIFT_SCHEMA"]
    tabla = f'"{esquema}".{tabla_raw(fuente)}'

    ruta = ruta_del_dia(base, fuente, fecha_proceso) / ARCHIVO_PARQUET
    parquet = pq.read_table(ruta)
    columnas = parquet.column_names
    filas = [tuple(fila.values()) for fila in parquet.to_pylist()]
    logger.info("%s: %d filas leídas de %s", fuente, len(filas), ruta)

    with conectar() as conexion, conexion.cursor() as cursor:
        cursor.execute(sql_crear_tabla(esquema, fuente))
        cursor.execute(f"DELETE FROM {tabla} WHERE _fecha_proceso = %s", (fecha_proceso,))

        for inicio in range(0, len(filas), TAMANO_LOTE):
            lote = filas[inicio : inicio + TAMANO_LOTE]
            valores = [valor for fila in lote for valor in fila]  # todas las filas en una sola lista
            cursor.execute(sql_insertar(esquema, fuente, columnas, len(lote)), valores)

        cursor.execute(f"SELECT COUNT(*) FROM {tabla} WHERE _fecha_proceso = %s", (fecha_proceso,))
        cargadas = cursor.fetchone()[0]
        if cargadas != len(filas):
            raise ValueError(
                f"{tabla}: el Parquet tiene {len(filas)} filas pero quedaron {cargadas} "
                f"con _fecha_proceso = {fecha_proceso}. No se guardó nada."
            )
        conexion.commit()

    logger.info("%s: %d filas cargadas en %s", fuente, cargadas, tabla)
    return cargadas
