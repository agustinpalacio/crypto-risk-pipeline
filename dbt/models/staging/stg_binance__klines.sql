-- Velas de Binance, limpias. Una fila es un par en una hora.
-- "interval" y "open" van entre comillas porque son palabras reservadas de Redshift.

select
    {{ dbt_utils.generate_surrogate_key(['symbol', '"interval"', 'open_time']) }} as vela_id,
    symbol,
    "interval" as intervalo,
    -- open_time son milisegundos desde el 1/1/1970 ("epoch"), en UTC
    timestamp 'epoch' + open_time / 1000 * interval '1 second' as hora_apertura,
    cast("open" as decimal(18, 8)) as precio_apertura,
    cast(high as decimal(18, 8)) as precio_maximo,
    cast(low as decimal(18, 8)) as precio_minimo,
    cast(close as decimal(18, 8)) as precio_cierre,
    cast(volume as decimal(28, 8)) as volumen_base,
    cast(quote_volume as decimal(28, 8)) as volumen_usdt,
    trades as cantidad_operaciones,
    _fecha_proceso as fecha_proceso
from {{ source('raw', 'raw_binance_klines') }}
