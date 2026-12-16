-- Ficha de instrumentos de Binance, limpia. Una fila es un símbolo en la foto de un día.

select
    {{ dbt_utils.generate_surrogate_key(['symbol', '_fecha_proceso']) }} as ficha_id,
    symbol,
    baseasset as moneda_base,
    quoteasset as moneda_cotizada,
    status as estado,
    cast(ticksize as decimal(18, 8)) as paso_precio,
    cast(stepsize as decimal(18, 8)) as paso_cantidad,
    cast(minnotional as decimal(18, 8)) as monto_minimo,
    -- servertime son milisegundos desde el 1/1/1970 ("epoch"), en UTC
    timestamp 'epoch' + servertime / 1000 * interval '1 second' as hora_foto,
    _fecha_proceso as fecha_proceso
from {{ source('raw', 'raw_binance_exchange_info') }}
