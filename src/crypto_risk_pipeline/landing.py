"""Landing: guarda en disco lo que se va a cargar a raw, en una carpeta por fuente y por día.

Es igual para todas las fuentes: la fuente es un parámetro, no código distinto.
"""

import json
import logging
from datetime import date
from pathlib import Path

import pandas as pd

logger = logging.getLogger(__name__)

ARCHIVO_PARQUET = "data.parquet"
ARCHIVO_RESPUESTA_CRUDA = "respuesta.json"


def ruta_del_dia(base: Path, fuente: str, fecha_proceso: date) -> Path:
    """Devuelve la carpeta del día: <base>/<fuente>/_fecha_proceso=AAAA-MM-DD.

    `base` es la carpeta del landing (por ejemplo data/landing). Para la misma
    fuente y fecha la ruta es siempre la misma: correr dos veces pisa los
    archivos en vez de duplicarlos. No crea nada.
    """
    return Path(base) / fuente / f"_fecha_proceso={fecha_proceso.isoformat()}"


def escribir_parquet(df: pd.DataFrame, base: Path, fuente: str, fecha_proceso: date) -> Path:
    """Guarda `df` como data.parquet en la carpeta del día y devuelve la ruta del archivo.

    Crea la carpeta si no existe. Si el archivo ya existía, lo pisa.
    """
    carpeta = ruta_del_dia(base, fuente, fecha_proceso)
    carpeta.mkdir(parents=True, exist_ok=True)  # crea también las carpetas de arriba
    ruta = carpeta / ARCHIVO_PARQUET
    df.to_parquet(ruta, index=False)  # index=False: no guardar el número de fila de pandas
    logger.info("%s: %d filas guardadas en %s", fuente, len(df), ruta)
    return ruta


def guardar_respuesta_cruda(
    respuesta: dict | list, base: Path, fuente: str, fecha_proceso: date
) -> Path:
    """Guarda la respuesta de la API tal cual, como respuesta.json en la carpeta del día.

    Se usa para las fuentes sin historia (la ficha): si un paso posterior falla,
    se reprocesa desde este archivo sin volver a llamar a la API.
    """
    carpeta = ruta_del_dia(base, fuente, fecha_proceso)
    carpeta.mkdir(parents=True, exist_ok=True)
    ruta = carpeta / ARCHIVO_RESPUESTA_CRUDA
    ruta.write_text(json.dumps(respuesta), encoding="utf-8")
    logger.info("%s: respuesta cruda guardada en %s", fuente, ruta)
    return ruta


def leer_respuesta_cruda(base: Path, fuente: str, fecha_proceso: date) -> dict | list:
    """Lee el respuesta.json del día, tal como se guardó.

    Si el archivo no existe, lanza un error con la ruta que buscó.
    """
    ruta = ruta_del_dia(base, fuente, fecha_proceso) / ARCHIVO_RESPUESTA_CRUDA
    logger.info("%s: leyendo la respuesta cruda de %s", fuente, ruta)
    return json.loads(ruta.read_text(encoding="utf-8"))
