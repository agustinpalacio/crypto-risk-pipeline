-- Calendario: los datos de cada día. Una fila es un día.
-- Cubre 2026 y 2027 completos (730 días), haya o no precios cargados.

with numeros as (

    {{ dbt_utils.generate_series(730) }}

),

dias as (

    select cast('2026-01-01' as date) + cast(generated_number as integer) - 1 as fecha
    from numeros

),

partes as (

    select
        fecha,
        cast(extract(year from fecha) as integer) as año,
        cast(extract(month from fecha) as integer) as mes,
        cast(extract(day from fecha) as integer) as dia,
        cast(extract(dow from fecha) as integer) as numero_dia  -- 0 es domingo y 6 es sábado
    from dias

)

select
    cast(to_char(fecha, 'YYYYMMDD') as integer) as fecha_id,
    fecha,
    año,
    mes,
    case mes
        when 1 then 'enero'
        when 2 then 'febrero'
        when 3 then 'marzo'
        when 4 then 'abril'
        when 5 then 'mayo'
        when 6 then 'junio'
        when 7 then 'julio'
        when 8 then 'agosto'
        when 9 then 'septiembre'
        when 10 then 'octubre'
        when 11 then 'noviembre'
        when 12 then 'diciembre'
    end as nombre_mes,
    dia,
    case numero_dia
        when 0 then 'domingo'
        when 1 then 'lunes'
        when 2 then 'martes'
        when 3 then 'miércoles'
        when 4 then 'jueves'
        when 5 then 'viernes'
        when 6 then 'sábado'
    end as nombre_dia,
    numero_dia in (0, 6) as es_fin_de_semana
from partes
