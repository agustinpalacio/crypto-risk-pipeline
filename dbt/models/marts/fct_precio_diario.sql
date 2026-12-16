-- Precio de cada par por día, en dólares y en pesos, y cuánto cambió contra el día anterior.
-- Una fila es un par en un día (UTC).

with precios as (

    select
        *,
        lag(precio_cierre) over (partition by symbol order by fecha) as cierre_anterior,
        lag(fecha) over (partition by symbol order by fecha) as fecha_anterior
    from {{ ref('int_precios_diarios') }}

)

select
    precios.precio_diario_id,
    cast(to_char(precios.fecha, 'YYYYMMDD') as integer) as fecha_id,
    instrumento.instrumento_id,
    precios.symbol,
    precios.fecha,
    precios.precio_apertura,
    precios.precio_maximo,
    precios.precio_minimo,
    precios.precio_cierre,
    precios.volumen_usdt,
    precios.cantidad_velas,
    -- Si falta el día anterior queda vacío: no se mezcla un cambio de varios días con uno diario
    case
        when precios.fecha_anterior = precios.fecha - 1
        then cast(precios.precio_cierre / precios.cierre_anterior - 1 as decimal(18, 8))
    end as retorno_diario,
    mep.mep_compra as dolar_mep,
    cast(precios.precio_cierre * mep.mep_compra as decimal(28, 8)) as precio_cierre_ars
from precios
left join {{ ref('stg_argentinadatos__mep') }} as mep
    on precios.fecha = mep.fecha
-- La versión de la moneda que valía ese día. Antes de la primera foto de la ficha no hay: queda vacío
left join {{ ref('dim_instrumento') }} as instrumento
    on precios.symbol = instrumento.symbol
    and precios.fecha >= instrumento.valido_desde
    and precios.fecha < instrumento.valido_hasta
