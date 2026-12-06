FROM apache/airflow:2.10.4-python3.11

USER airflow
RUN pip install --no-cache-dir \
    "mysql-connector-python==9.5.0" \
    "paho-mqtt==2.2.0" \
    "psycopg[binary]==3.3.9" \
    "pymongo==4.18.3"

COPY --chown=airflow:root dags /opt/airflow/dags
COPY --chown=airflow:root src /opt/airflow/src
COPY --chown=airflow:root database /opt/airflow/database
COPY --chown=airflow:root docker/airflow/entrypoint.sh /opt/airflow/entrypoint.sh
RUN sed -i 's/\r$//' /opt/airflow/entrypoint.sh && chmod +x /opt/airflow/entrypoint.sh

ENTRYPOINT ["/opt/airflow/entrypoint.sh"]
