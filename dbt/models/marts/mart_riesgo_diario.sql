-- Métricas de riesgo de cada par por día: la tabla de consumo final.
-- Una fila es un par en un día (UTC). El riesgo se mide en dólares.

-- Las últimas 30 filas de cada par: el día de la fila y los 29 anteriores
{% set ultimos_30_dias = "over (partition by symbol order by fecha rows between 29 preceding and current row)" %}

with movimiento_del_dia as (

    -- Un día completo tiene 24 retornos por hora. Con menos, la volatilidad quedaría más baja de lo real
    select
        symbol,
        fecha,
        case when count(retorno_horario) = 24 then sqrt(sum(power(cast(retorno_horario as double precision), 2))) end
            as volatilidad_realizada
    from {{ ref('fct_precio_horario') }}
    group by symbol, fecha

),

retornos as (

    select
        precios.symbol,
        precios.fecha_id,
        precios.instrumento_id,
        precios.fecha,
        precios.precio_cierre,
        precios.precio_cierre_ars,
        precios.retorno_diario,
        cast(precios.retorno_diario as double precision) as retorno,
        cast(btc.retorno_diario as double precision) as retorno_btc,
        movimiento_del_dia.volatilidad_realizada
    from {{ ref('fct_precio_diario') }} as precios
    left join {{ ref('fct_precio_diario') }} as btc
        on precios.fecha = btc.fecha and btc.symbol = 'BTCUSDT'
    left join movimiento_del_dia
        on precios.symbol = movimiento_del_dia.symbol and precios.fecha = movimiento_del_dia.fecha

),

ventana as (

    select
        *,
        count(retorno) {{ ultimos_30_dias }} as cantidad_retornos,
        stddev_samp(retorno) {{ ultimos_30_dias }} as desvio,
        max(precio_cierre) {{ ultimos_30_dias }} as maximo,
        -- Piezas de la correlación: Redshift no tiene una función que la calcule
        count(retorno * retorno_btc) {{ ultimos_30_dias }} as cantidad_pares,
        avg(retorno * retorno_btc) {{ ultimos_30_dias }} as promedio_producto,
        avg(retorno) {{ ultimos_30_dias }} as promedio,
        avg(retorno_btc) {{ ultimos_30_dias }} as promedio_btc,
        stddev_pop(retorno) {{ ultimos_30_dias }} as desvio_pop,
        stddev_pop(retorno_btc) {{ ultimos_30_dias }} as desvio_pop_btc
    from retornos

),

metricas as (

    -- Sin 30 retornos no hay historia suficiente: la métrica queda vacía
    select
        *,
        case when cantidad_retornos = 30 then desvio end as volatilidad_30d,
        case when cantidad_retornos = 30 then 1.65 * desvio end as var_95,
        case when cantidad_retornos = 30 then precio_cierre / maximo - 1 end as caida_maximo_30d,
        case
            when cantidad_pares = 30
            then (promedio_producto - promedio * promedio_btc) / nullif(desvio_pop * desvio_pop_btc, 0)
        end as correlacion_btc_30d
    from ventana

)

select
    {{ dbt_utils.generate_surrogate_key(['symbol', 'fecha']) }} as riesgo_diario_id,
    fecha_id,
    instrumento_id,
    symbol,
    fecha,
    precio_cierre,
    precio_cierre_ars,
    retorno_diario,
    cast(volatilidad_30d as decimal(18, 8)) as volatilidad_30d,
    cast(volatilidad_realizada as decimal(18, 8)) as volatilidad_realizada,
    cast(var_95 as decimal(18, 8)) as var_95,
    -- La pérdida de hoy contra el VaR de ayer: controla si la predicción se cumplió
    -retorno > lag(var_95) over (partition by symbol order by fecha) as supero_var,
    cast(caida_maximo_30d as decimal(18, 8)) as caida_maximo_30d,
    cast(correlacion_btc_30d as decimal(18, 8)) as correlacion_btc_30d
from metricas
