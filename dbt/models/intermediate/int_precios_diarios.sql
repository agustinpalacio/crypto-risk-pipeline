-- Precios por día: resume las velas de cada hora. Una fila es un par en un día (UTC).

with velas_numeradas as (

    -- Numera las velas de cada par y día, para reconocer la primera y la última
    select
        *,
        cast(hora_apertura as date) as fecha,
        row_number() over (
            partition by symbol, cast(hora_apertura as date)
            order by hora_apertura
        ) as orden,
        row_number() over (
            partition by symbol, cast(hora_apertura as date)
            order by hora_apertura desc
        ) as orden_inverso
    from {{ ref('stg_binance__klines') }}

)

select
    {{ dbt_utils.generate_surrogate_key(['symbol', 'fecha']) }} as precio_diario_id,
    symbol,
    fecha,
    max(case when orden = 1 then precio_apertura end) as precio_apertura,
    max(precio_maximo) as precio_maximo,
    min(precio_minimo) as precio_minimo,
    max(case when orden_inverso = 1 then precio_cierre end) as precio_cierre,
    sum(volumen_base) as volumen_base,
    sum(volumen_usdt) as volumen_usdt,
    sum(cantidad_operaciones) as cantidad_operaciones,
    count(*) as cantidad_velas
from velas_numeradas
group by symbol, fecha
