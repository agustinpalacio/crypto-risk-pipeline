-- Precio de cada par por hora y cuánto cambió contra la hora anterior.
-- Una fila es un par en una hora (UTC).

with velas as (

    select
        *,
        cast(hora_apertura as date) as fecha,
        lag(precio_cierre) over (partition by symbol order by hora_apertura) as cierre_anterior,
        lag(hora_apertura) over (partition by symbol order by hora_apertura) as hora_anterior
    from {{ ref('stg_binance__klines') }}

)

select
    {{ dbt_utils.generate_surrogate_key(['velas.symbol', 'velas.hora_apertura']) }} as precio_horario_id,
    cast(to_char(velas.fecha, 'YYYYMMDD') as integer) as fecha_id,
    instrumento.instrumento_id,
    velas.symbol,
    velas.fecha,
    velas.hora_apertura,
    velas.precio_cierre,
    -- Si falta la hora anterior queda vacío: no se mezcla un cambio de varias horas con uno de una
    case
        when velas.hora_anterior = velas.hora_apertura - interval '1 hour'
        then cast(velas.precio_cierre / velas.cierre_anterior - 1 as decimal(18, 8))
    end as retorno_horario
from velas
-- La versión de la moneda que valía ese día. Antes de la primera foto de la ficha no hay: queda vacío
left join {{ ref('dim_instrumento') }} as instrumento
    on velas.symbol = instrumento.symbol
    and velas.fecha >= instrumento.valido_desde
    and velas.fecha < instrumento.valido_hasta
