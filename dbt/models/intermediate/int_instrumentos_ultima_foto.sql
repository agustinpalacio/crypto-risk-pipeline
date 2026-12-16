-- La ficha más nueva de Binance: es lo que el snapshot compara contra el historial.
-- Una fila es un símbolo.

select
    symbol,
    moneda_base,
    moneda_cotizada,
    estado,
    paso_precio,
    paso_cantidad,
    monto_minimo,
    fecha_proceso
from {{ ref('stg_binance__exchange_info') }}
where fecha_proceso = (select max(fecha_proceso) from {{ ref('stg_binance__exchange_info') }})
