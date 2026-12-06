FROM apache/airflow:2.10.4-python3.11

USER airflow
RUN pip install --no-cache-dir \
    "mysql-connector-python==9.5.0" \
    "paho-mqtt==2.2.0" \
    "psycopg[binary]==3.3.9" \
    "pymongo==4.18.3"

COPY --chown=airflow:root src/dags /opt/airflow/dags
COPY --chown=airflow:root src/bus_pipeline /opt/airflow/src/bus_pipeline
COPY --chown=airflow:root src/database /opt/airflow/src/database
COPY --chown=airflow:root src/docker/airflow/entrypoint.sh /opt/airflow/entrypoint.sh
RUN sed -i 's/\r$//' /opt/airflow/entrypoint.sh && chmod +x /opt/airflow/entrypoint.sh

ENTRYPOINT ["/opt/airflow/entrypoint.sh"]
