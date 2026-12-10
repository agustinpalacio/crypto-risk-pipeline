"""Preparación para raw de los datos de ArgentinaDatos: dólar MEP."""

from datetime import date

import pandas as pd
import pyarrow as pa

from crypto_risk_pipeline.transform.schema import aplicar_esquema

# Campos que trae la API, con el tipo con el que vienen
MEP_CAMPOS = {
    "casa": pa.string(),
    "compra": pa.float64(),
    "venta": pa.float64(),
    "fecha": pa.string(),  # texto como viene; pasarla a fecha le toca a dbt
}

# Columnas de raw.argentinadatos_mep: los campos de la API más los metadatos
MEP_ESQUEMA = {
    **MEP_CAMPOS,
    "_fecha_proceso": pa.date32(),
}


def transform_mep(respuesta: dict, fecha_proceso: date) -> pd.DataFrame:
    """Arma la tabla del MEP lista para raw: una fila, con tipos fijos.

    No cambia ningún valor. Control de esquema estricto: si la respuesta no
    tiene exactamente los campos esperados, lanza un error que dice cuáles
    faltan y cuáles sobran.
    """
    esperados = set(MEP_CAMPOS)
    recibidos = set(respuesta)
    if recibidos != esperados:
        raise ValueError(
            "El MEP no tiene los campos esperados. "
            f"Faltan: {sorted(esperados - recibidos)}. Sobran: {sorted(recibidos - esperados)}."
        )

    df = pd.DataFrame([respuesta])  # un diccionario = una fila
    df["_fecha_proceso"] = fecha_proceso
    return aplicar_esquema(df, MEP_ESQUEMA)
