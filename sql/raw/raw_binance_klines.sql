-- Velas de Binance, tal como vienen de la API (una fila por vela).
-- {schema} lo reemplaza Python con REDSHIFT_SCHEMA. Va entre comillas porque el nombre empieza con números.
-- "interval", "open" e "ignore" van entre comillas porque son palabras reservadas de Redshift.
-- _raw_id lo numera Redshift solo al insertar: identifica la fila cargada y cambia si se recarga el día.
CREATE TABLE IF NOT EXISTS "{schema}".raw_binance_klines (
    _raw_id                 BIGINT IDENTITY(1, 1),
    symbol                  VARCHAR(64),
    "interval"              VARCHAR(64),
    open_time               BIGINT,
    "open"                  VARCHAR(64),
    high                    VARCHAR(64),
    low                     VARCHAR(64),
    close                   VARCHAR(64),
    volume                  VARCHAR(64),
    close_time              BIGINT,
    quote_volume            VARCHAR(64),
    trades                  BIGINT,
    taker_buy_base_volume   VARCHAR(64),
    taker_buy_quote_volume  VARCHAR(64),
    "ignore"                VARCHAR(64),
    _fecha_proceso          DATE NOT NULL,
    _cargado_en             TIMESTAMP DEFAULT GETDATE()
)
SORTKEY (_fecha_proceso);
