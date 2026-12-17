# La receta de la imagen: Airflow + el código del pipeline + dbt.
# Primero las librerías y después el código: así, si solo cambia el código, Docker reutiliza
# lo ya instalado y la imagen se arma en segundos.

# Punto de partida: la imagen oficial de Airflow, en su versión liviana
FROM apache/airflow:slim-3.4.1-python3.12

# Para que Airflow pueda hablar con su propia base de datos (Postgres)
RUN uv pip install --no-cache "apache-airflow==3.4.1" "apache-airflow-providers-postgres==7.1.2"

# Carpeta del proyecto dentro de la imagen
WORKDIR /opt/airflow/pipeline

# Las librerías del pipeline. Se instalan junto a Airflow (--inexact: sin borrar lo que ya estaba)
ENV UV_PROJECT_ENVIRONMENT=/home/airflow/.local
COPY --chown=airflow:0 pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --inexact --no-cache --no-install-project

# dbt, en su propio entorno (dbt/.venv): necesita otra versión de redshift-connector
COPY --chown=airflow:0 dbt/pyproject.toml dbt/uv.lock dbt/.python-version dbt/
RUN cd dbt && UV_PROJECT_ENVIRONMENT=.venv uv sync --locked --no-cache

# El código que pide, guarda y carga los datos, y los modelos de dbt
COPY --chown=airflow:0 README.md ./
COPY --chown=airflow:0 src/ src/
COPY --chown=airflow:0 sql/ sql/
COPY --chown=airflow:0 dbt/ dbt/

# Instala el código, para que el DAG pueda importar sus funciones, y los paquetes de dbt
RUN uv sync --locked --no-dev --inexact --no-cache && cd dbt && .venv/bin/dbt deps

# Airflow espera arrancar desde su carpeta
WORKDIR /opt/airflow
