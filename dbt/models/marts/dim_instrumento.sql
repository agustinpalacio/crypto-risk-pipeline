-- Datos de cada símbolo, con el historial de sus cambios (SCD2).
-- Una fila es una versión: un símbolo tiene una fila por cada etapa.

select
    {{ dbt_utils.generate_surrogate_key(['symbol', 'dbt_valid_from']) }} as instrumento_id,
    symbol,
    moneda_base,
    moneda_cotizada,
    estado,
    paso_precio,
    paso_cantidad,
    monto_minimo,
    dbt_valid_from as valido_desde,
    dbt_valid_to as valido_hasta,
    dbt_valid_to = cast('9999-12-31' as date) as es_actual
from {{ ref('snap_instrumentos') }}
