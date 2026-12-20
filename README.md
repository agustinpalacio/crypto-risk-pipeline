# crypto-risk-pipeline

Pipeline diario que responde: **¿qué tan riesgosa es cada criptomoneda hoy, y cuánto vale en dólares y en pesos?**

**Video:** [el pipeline funcionando y las decisiones de diseño](https://drive.google.com/file/d/1cG8jOdQriCfKg9XwSArU6inCR7OkYUM8/view)

## Arquitectura

```
APIs ──► pedir y preparar ──► Parquet ──────► raw_ ──► stg_ ──► int_ ──► fct_ / dim_ / mart_
         (Python)             (data/landing)  └──────────── Redshift, transformado con dbt ─────┘

Airflow corre todo una vez por día. Docker Compose levanta Airflow con un solo comando.
```

Es un ELT: los datos llegan a Redshift tal como vienen (`raw_`) y toda la lógica está en dbt.

## Fuentes

| Fuente | Qué trae | Filas por día |
|---|---|---|
| Binance `/api/v3/klines` | Velas de 1 hora de cada moneda contra USDT | 240 |
| Binance `/api/v3/exchangeInfo` | Ficha de todos los símbolos: estado y reglas de operación | ~3.770 |
| ArgentinaDatos `/v1/cotizaciones/dolares/bolsa/{fecha}` | Dólar MEP del día | 1 |

Monedas: BTC, ETH, BNB, SOL, XRP, ADA, DOGE, AVAX, LINK y LTC.

## Cómo correrlo

Requisito: Docker Desktop abierto.

1. Clonar el repo y entrar a la carpeta.
2. Copiar `.env.example` como `.env` y completarlo:
   - `REDSHIFT_*`: los datos de conexión a Redshift.
   - `POSTGRES_PASSWORD` y `AIRFLOW_JWT_SECRET`: claves internas de Airflow. Se inventan; usar solo letras, números y guiones bajos.
3. Levantar todo (la primera vez arma la imagen y tarda unos minutos):
   ```
   docker compose up -d
   ```
4. Abrir `http://localhost:8080`. Entra sin usuario, y solo se puede abrir desde la misma computadora.
5. En **Dags**, activar `pipeline_diario`. Corre todos los días desde el 16/12/2026 hasta ayer, de a uno.

Para apagar: `docker compose down`. El historial de Airflow se conserva; `docker compose down -v` lo borra.

**Cargar días anteriores.** Las métricas de 30 días necesitan 31 días de precios. Con el DAG activado:

```
docker compose exec scheduler airflow backfill create --dag-id pipeline_diario --from-date 2026-10-17 --to-date 2026-12-15
```

**Cambiar las monedas.** En la página, **Admin → Variables**: agregar la clave `pares` con una lista JSON, por ejemplo `["BTCUSDT", "ETHUSDT"]`. Sin esa variable se usan las 10 del código.

**Tests.** Con [uv](https://docs.astral.sh/uv/): `uv run pytest`.

## El DAG

```
                ┌─ pedir_velas ───────────────────► cargar_velas ─┐
crear_tablas ───┼─ pedir_mep ─────────────────────► cargar_mep ───┼─► dbt_build
                └─ pedir_ficha ─► preparar_ficha ─► cargar_ficha ─┘
```

- **crear_tablas:** crea las tablas `raw_` si no existen, para que dbt funcione en un Redshift vacío.
- **pedir:** llama a la API, arma la tabla sin cambiar valores y guarda un Parquet en `data/landing/<fuente>/_fecha_proceso=AAAA-MM-DD/`.
- **cargar:** lleva ese Parquet a su tabla `raw_`.
- **dbt_build:** arma los modelos, actualiza el historial de instrumentos y corre los tests.

| Requisito | Cómo se cumple |
|---|---|
| Extracción incremental | Cada corrida pide solo su día. La fecha sale de `data_interval_start`, nunca de la fecha de hoy. |
| Idempotencia | La carga borra las filas de ese `_fecha_proceso` y las vuelve a insertar, en una transacción. Antes del commit cuenta las filas: si no coinciden con el Parquet, se deshace todo. |
| Horario | 00:00 UTC (21:00 en Argentina), con `CronDataIntervalTimetable`: procesa el día que terminó. |
| Reintentos | 3 por tarea, cada 5 minutos, y 1 para `dbt_build`; dbt además reintenta hasta 5 veces si se corta la conexión. `pedir_mep` reintenta cada 1 hora durante un día, porque ArgentinaDatos publica el dólar después de las 21:00. |

- **`catchup=True`:** si la máquina estuvo apagada, corre los días que faltaron.
- **`max_active_runs=1`:** un día por vez y en orden, porque el historial de instrumentos compara cada foto con la anterior.
- **Si falla una carga, dbt no corre**, para no armar tablas con datos incompletos.

**La ficha de instrumentos es un caso aparte:** Binance solo muestra la de este momento, no la de un día pasado.
- La respuesta se guarda tal cual en `respuesta.json` antes de prepararla. Si falla un paso posterior, se reprocesa sin volver a pedirla.
- Si la foto de ese día ya existe, no se pide otra.
- Si la corrida está atrasada más de un día, la ficha se saltea y el resto sigue: una foto de hoy no puede pasar por la de otro día.

## Modelo de datos

Todas las tablas están en un solo esquema; la capa se distingue por el prefijo.

| Capa | Tablas | Qué hace |
|---|---|---|
| raw | `raw_binance_klines`, `raw_binance_exchange_info`, `raw_argentinadatos_mep` | El dato tal como viene, más `_fecha_proceso`, `_cargado_en` y `_raw_id` |
| stg (vistas) | `stg_binance__klines`, `stg_binance__exchange_info`, `stg_argentinadatos__mep` | Elige columnas, las renombra y convierte tipos |
| int (vistas) | `int_precios_diarios`, `int_instrumentos_ultima_foto` | Resume las 24 velas de cada día; toma la foto más nueva de la ficha |
| marts (tablas) | Abajo | Hechos, dimensiones y la tabla de consumo |

| Tabla | Una fila es | Contenido |
|---|---|---|
| `mart_riesgo_diario` | Una moneda en un día | Precio en USDT y en pesos, retorno, volatilidad de 30 días, volatilidad realizada, VaR 95%, si se superó el VaR, caída desde el máximo de 30 días, correlación con BTC |
| `fct_precio_diario` | Una moneda en un día | Apertura, máximo, mínimo, cierre, volumen, dólar MEP, cierre en pesos, retorno |
| `fct_precio_horario` | Una moneda en una hora | Cierre y retorno por hora |
| `dim_instrumento` | Una versión de un símbolo (SCD2) | Estado y reglas de operación, con `valido_desde`, `valido_hasta` y `es_actual` |
| `dim_fecha` | Un día de 2026 o 2027 | Año, mes, día de la semana, fin de semana |

`dim_instrumento` sale del snapshot `snap_instrumentos`: compara cada foto de la ficha con la anterior y, si cambió el estado o una regla, cierra la versión vieja y abre una nueva. Por ejemplo, PNUTUSDC pasó de `TRADING` a `BREAK` el 15/12/2026, y las dos versiones quedaron guardadas.

## Decisiones de diseño

| Decisión | Por qué |
|---|---|
| ELT: el dato crudo va a Redshift y la lógica a dbt | Si cambia un cálculo, se rehace desde raw sin volver a llamar a las APIs. |
| La preparación en Python no cambia valores y fija el tipo de cada columna | Todos los Parquet de una fuente tienen el mismo esquema, haya datos o no. |
| La preparación frena si la API cambia de forma | Las velas son 12 valores sin nombre: si Binance agrega uno, es mejor fallar que cargar datos corridos. |
| Landing en una carpeta local, no en S3 | Solo hay credenciales de Redshift. Los Parquet permiten recargar sin llamar a las APIs. |
| Un solo esquema, capas por prefijo | El usuario de Redshift no puede crear esquemas. |
| El riesgo se mide en dólares; el precio también se muestra en pesos, con el MEP comprador | Separa el riesgo de la moneda del riesgo del dólar en Argentina. |
| Ids calculados con un hash de la clave natural | Si se rearma la tabla, el id no cambia. Redshift no controla duplicados: lo hacen los tests `unique`. |
| Sin 30 retornos, las métricas de 30 días quedan vacías | Con menos días, el riesgo parecería más bajo de lo que es. |
| Los marts son tablas que se rearman en cada corrida | Son chicas (una fila por moneda y día) y así siempre quedan coherentes con raw. |
| dbt en un entorno propio dentro de la imagen | Necesita una versión de `redshift-connector` distinta de la que usa la carga. |
| `LocalExecutor` | Alcanza para este volumen y no suma Redis ni workers. |
| Credenciales y claves solo en `.env` | Nada secreto en el repo ni en la imagen. |

## Archivos

```
dags/pipeline_diario.py            El DAG: tareas, orden, horario y reintentos
src/crypto_risk_pipeline/
  extract/http_client.py           GET con timeout; los errores dicen qué se pedía
  extract/binance.py               Velas (paginadas) y ficha de instrumentos
  extract/argentinadatos.py        Dólar MEP de un día
  prepare/schema.py                Arma tablas con tipos fijos por columna
  prepare/binance.py               Velas y ficha a tabla; aplana los filtros de la ficha
  prepare/argentinadatos.py        MEP a tabla
  landing.py                       Rutas y escritura del Parquet y de la respuesta cruda
  load.py                          Crea las tablas raw y carga un día en una transacción
sql/raw/                           CREATE TABLE de cada tabla raw
dbt/
  models/staging/                  Vistas stg_, fuentes y sus tests
  models/intermediate/             Vistas int_ y sus tests
  models/marts/                    Tablas fct_, dim_ y mart_, y sus tests
  snapshots/snap_instrumentos.yml  Historial de instrumentos (SCD2)
  profiles.yml                     Conexión a Redshift; lee las credenciales del entorno
tests/                             Tests de Python; no se conectan a Redshift
Dockerfile                         Imagen: Airflow, el código del pipeline y dbt
docker-compose.yml                 Postgres de Airflow, preparación inicial, api-server, dag-processor y scheduler
.github/workflows/ci.yml           Corre los tests en cada Pull Request
.env.example                       Las variables a completar
```

## Calidad

- **21 tests de Python** (pytest) sobre la preparación, el landing y la carga, incluidos los casos en que el pipeline tiene que frenar.
- **CI:** en cada Pull Request, GitHub Actions instala las versiones exactas de `uv.lock` y corre los tests.
- **57 tests de dbt:** ids únicos y no vacíos, relaciones entre hechos y dimensiones, valores aceptados y rangos. Los que detectan datos válidos pero inesperados, como un estado de instrumento nuevo, avisan sin frenar.

## Extras

| Extra | Dónde está |
|---|---|
| Tabla SCD2 | `dim_instrumento`, a partir de `snap_instrumentos` |
| Esquema estrella | `fct_precio_diario` y `fct_precio_horario`, con `dim_fecha` y `dim_instrumento` |
| ELT en capas | raw → stg → int → marts |
| Múltiples fuentes | Binance y ArgentinaDatos, cruzadas en `fct_precio_diario` |
| Data marts | `mart_riesgo_diario` |
| dbt | Carpeta `dbt/`: 10 modelos, 1 snapshot y 57 tests |
| Airflow Variables | `pares`: las monedas se cambian sin tocar el código |
| Múltiples PRs | Un PR por etapa, cada uno con descripción y tests en verde |

## Limitaciones y mejoras

- Los precios son solo de Binance, y se toma 1 USDT = 1 USD.
- El MEP de los fines de semana repite el último día hábil.
- El VaR supone que las caídas extremas son raras; en cripto pasan más seguido, así que subestima el riesgo.
- Las monedas se eligieron hoy, entre las que siguen operando: la historia tiene sesgo de supervivencia.
- El historial de instrumentos empieza el 11/12/2026, con la primera foto. Los días anteriores no tienen `instrumento_id`.
- Corre en una computadora. En producción iría en un servidor siempre prendido, con usuarios en la página de Airflow y el landing en S3.

