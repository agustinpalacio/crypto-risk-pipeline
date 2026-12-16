-- Dólar MEP, limpio. Una fila es un día.

select
    {{ dbt_utils.generate_surrogate_key(['fecha']) }} as mep_id,
    cast(fecha as date) as fecha,
    cast(compra as decimal(18, 4)) as mep_compra,
    cast(venta as decimal(18, 4)) as mep_venta,
    _fecha_proceso as fecha_proceso
from {{ source('raw', 'raw_argentinadatos_mep') }}
