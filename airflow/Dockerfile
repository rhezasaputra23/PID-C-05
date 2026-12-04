FROM apache/airflow:2.10.5-python3.11

ARG AIRFLOW_VERSION=2.10.5
ARG PYTHON_VERSION=3.11

COPY airflow/requirements.txt /requirements.txt
RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
    -r /requirements.txt

COPY airflow/dags/ /opt/airflow/dags/
COPY airflow/docker_entrypoint.py /opt/airflow/project/airflow/docker_entrypoint.py
COPY airflow/init/ /opt/airflow/project/airflow/init/
COPY airflow/tests/ /opt/airflow/project/airflow/tests/
COPY storage/etl/ /opt/airflow/project/storage/etl/
COPY storage/mongodb/raw_telemetry.py /opt/airflow/project/storage/mongodb/raw_telemetry.py
COPY storage/mysql/load_master_data.py /opt/airflow/project/storage/mysql/load_master_data.py
COPY storage/postgresql/loader.py /opt/airflow/project/storage/postgresql/loader.py
COPY data/routes/*.json /opt/airflow/project/data/routes/

ENV PYTHONPATH="/opt/airflow/project:/opt/airflow/dags"
