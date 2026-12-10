"""Tipos fijos por columna, compartidos por todas las transformaciones."""

import pandas as pd
import pyarrow as pa


def aplicar_esquema(df: pd.DataFrame, esquema: dict[str, pa.DataType]) -> pd.DataFrame:
    """Deja `df` con las columnas de `esquema`, en ese orden y con esos tipos.

    Así todos los Parquet de una fuente tienen el mismo esquema, aunque la tabla
    venga vacía. Si una columna falta o un valor no se puede convertir al tipo
    pedido, lanza un error.
    """
    tipos = {columna: pd.ArrowDtype(tipo) for columna, tipo in esquema.items()}
    return df[list(esquema)].astype(tipos)
