"""El pipeline de todos los días: trae los datos de ayer, los carga en Redshift y corre dbt.

                ┌─ velas:  pedir → cargar ─────────────┐
crear tablas ───┼─ MEP:    pedir → cargar ─────────────┼─► dbt
                └─ ficha:  pedir → preparar → cargar ──┘
"""

import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pandas as pd
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import CronDataIntervalTimetable, Variable, dag, task
from airflow.sdk.exceptions import AirflowSkipException

from crypto_risk_pipeline.extract.argentinadatos import extract_mep
from crypto_risk_pipeline.extract.binance import extract_exchange_info, extract_klines
from crypto_risk_pipeline.landing import (
    ARCHIVO_RESPUESTA_CRUDA,
    escribir_parquet,
    guardar_respuesta_cruda,
    leer_respuesta_cruda,
    ruta_del_dia,
)
from crypto_risk_pipeline.load import cargar_raw, crear_tabla_raw
from crypto_risk_pipeline.prepare.argentinadatos import prepare_mep
from crypto_risk_pipeline.prepare.binance import prepare_exchange_info, prepare_klines

logger = logging.getLogger(__name__)

# Dónde se guardan los Parquet (dentro del contenedor; en la PC es la carpeta data/landing)
LANDING = Path("/opt/airflow/data/landing")

# Las tres fuentes: el nombre de su carpeta en el landing y de su tabla raw
VELAS = "binance_klines"
MEP = "argentinadatos_mep"
FICHA = "binance_exchange_info"

# Las monedas que se piden si no existe la Variable "pares" en Airflow
PARES_POR_DEFECTO = [
    "BTCUSDT",
    "ETHUSDT",
    "BNBUSDT",
    "SOLUSDT",
    "XRPUSDT",
    "ADAUSDT",
    "DOGEUSDT",
    "AVAXUSDT",
    "LINKUSDT",
    "LTCUSDT",
]


@dag(
    # Una corrida por día, a las 00:00 UTC (21:00 de Argentina), que procesa el día que terminó
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 16, tzinfo=UTC),  # el primer día que procesa
    catchup=True,  # si faltó algún día, lo corre al volver a prender
    max_active_runs=1,  # un día por vez, en orden: el historial de instrumentos lo necesita
    default_args={"retries": 3, "retry_delay": timedelta(minutes=5)},  # si un paso falla
)
def pipeline_diario():
    # --- Crea las tablas raw si no existen: hace falta la primera vez, en un Redshift vacío ---
    @task
    def crear_tablas():
        for fuente in (VELAS, MEP, FICHA):
            crear_tabla_raw(fuente)

    # --- Velas: las 24 del día, de cada moneda ---
    @task
    def pedir_velas(data_interval_start=None, data_interval_end=None):
        dia = data_interval_start.date()
        pares = Variable.get("pares", default=PARES_POR_DEFECTO, deserialize_json=True)
        tablas = []
        for par in pares:
            velas = extract_klines(par, data_interval_start, data_interval_end)
            tablas.append(prepare_klines(velas, par, "1h", dia))
        escribir_parquet(pd.concat(tablas, ignore_index=True), LANDING, VELAS, dia)

    @task
    def cargar_velas(data_interval_start=None):
        cargar_raw(LANDING, VELAS, data_interval_start.date())

    # --- Dólar MEP: el valor del día ---
    # ArgentinaDatos lo publica después de las 21:00: si todavía no está, reintenta cada hora durante un día
    @task(retries=24, retry_delay=timedelta(hours=1))
    def pedir_mep(data_interval_start=None):
        dia = data_interval_start.date()
        escribir_parquet(prepare_mep(extract_mep(dia), dia), LANDING, MEP, dia)

    @task
    def cargar_mep(data_interval_start=None):
        cargar_raw(LANDING, MEP, data_interval_start.date())

    # --- Ficha de instrumentos: Binance solo muestra la de este momento ---
    @task
    def pedir_ficha(data_interval_start=None, data_interval_end=None):
        dia = data_interval_start.date()
        if (ruta_del_dia(LANDING, FICHA, dia) / ARCHIVO_RESPUESTA_CRUDA).exists():
            logger.info("La foto del %s ya está guardada: no se pide otra", dia)
            return
        # Corrida atrasada: la ficha de hoy no sirve para un día viejo, así que se saltea
        if datetime.now(UTC) >= data_interval_end + timedelta(days=1):
            raise AirflowSkipException(f"Ya no se puede pedir la ficha del {dia}")
        guardar_respuesta_cruda(extract_exchange_info(), LANDING, FICHA, dia)

    @task
    def preparar_ficha(data_interval_start=None):
        dia = data_interval_start.date()
        respuesta = leer_respuesta_cruda(LANDING, FICHA, dia)
        escribir_parquet(prepare_exchange_info(respuesta, dia), LANDING, FICHA, dia)

    @task
    def cargar_ficha(data_interval_start=None):
        cargar_raw(LANDING, FICHA, data_interval_start.date())

    # --- dbt: arma las tablas finales y corre los tests ---
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command="cd /opt/airflow/pipeline/dbt && .venv/bin/dbt build",
        trigger_rule="none_failed",  # corre si ninguna carga falló, aunque la ficha se saltee
        retries=1,
    )

    # El orden: primero las tablas, después las tres ramas a la vez y, cuando terminan, dbt
    tablas = crear_tablas()
    tablas >> pedir_velas() >> cargar_velas() >> dbt_build
    tablas >> pedir_mep() >> cargar_mep() >> dbt_build
    tablas >> pedir_ficha() >> preparar_ficha() >> cargar_ficha() >> dbt_build


pipeline_diario()
