-- Ficha de instrumentos de Binance, aplanada en la preparación (una fila por símbolo y día).
-- {schema} lo reemplaza Python con REDSHIFT_SCHEMA. Va entre comillas porque el nombre empieza con números.
-- Los nombres son los de la API; Redshift los guarda en minúsculas (baseAsset -> baseasset).
CREATE TABLE IF NOT EXISTS "{schema}".raw_binance_exchange_info (
    symbol                  VARCHAR(64),
    status                  VARCHAR(64),
    baseAsset               VARCHAR(64),
    quoteAsset              VARCHAR(64),
    isSpotTradingAllowed    BOOLEAN,
    isMarginTradingAllowed  BOOLEAN,
    tickSize                VARCHAR(64),
    stepSize                VARCHAR(64),
    minNotional             VARCHAR(64),
    serverTime              BIGINT,
    _fecha_proceso          DATE NOT NULL,
    _cargado_en             TIMESTAMP DEFAULT GETDATE()
)
SORTKEY (_fecha_proceso);
