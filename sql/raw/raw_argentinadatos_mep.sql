-- Dólar MEP de ArgentinaDatos, tal como viene de la API (una fila por día).
-- {schema} lo reemplaza Python con REDSHIFT_SCHEMA. Va entre comillas porque el nombre empieza con números.
-- _raw_id lo numera Redshift solo al insertar: identifica la fila cargada y cambia si se recarga el día.
CREATE TABLE IF NOT EXISTS "{schema}".raw_argentinadatos_mep (
    _raw_id                 BIGINT IDENTITY(1, 1),
    casa                    VARCHAR(64),
    compra                  DOUBLE PRECISION,
    venta                   DOUBLE PRECISION,
    fecha                   VARCHAR(64),
    _fecha_proceso          DATE NOT NULL,
    _cargado_en             TIMESTAMP DEFAULT GETDATE()
)
SORTKEY (_fecha_proceso);
