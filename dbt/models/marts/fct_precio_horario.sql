-- Precio de cada par por hora y cuánto cambió contra la hora anterior.
-- Una fila es un par en una hora (UTC).

with velas as (

    select
        *,
        lag(precio_cierre) over (partition by symbol order by hora_apertura) as cierre_anterior,
        lag(hora_apertura) over (partition by symbol order by hora_apertura) as hora_anterior
    from {{ ref('stg_binance__klines') }}

)

select
    {{ dbt_utils.generate_surrogate_key(['symbol', 'hora_apertura']) }} as precio_horario_id,
    cast(to_char(hora_apertura, 'YYYYMMDD') as integer) as fecha_id,
    symbol,
    cast(hora_apertura as date) as fecha,
    hora_apertura,
    precio_cierre,
    -- Si falta la hora anterior queda vacío: no se mezcla un cambio de varias horas con uno de una
    case
        when hora_anterior = hora_apertura - interval '1 hour'
        then cast(precio_cierre / cierre_anterior - 1 as decimal(18, 8))
    end as retorno_horario
from velas
