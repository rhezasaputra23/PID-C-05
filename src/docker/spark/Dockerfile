FROM apache/spark:4.3.0-scala2.13-java25-python3-ubuntu

USER root
RUN python3 -m pip install --no-cache-dir \
    "pymongo==4.18.3" \
    "mysql-connector-python==9.5.0" \
    "psycopg[binary]==3.3.9"

COPY src/bus_pipeline/streaming.py /opt/app/streaming.py
COPY src/bus_pipeline/signature.py /opt/app/signature.py
COPY src/bus_pipeline/data_quality.py /opt/app/data_quality.py
COPY src/bus_pipeline/kpi.py /opt/app/kpi.py
COPY src/database/signature.sql /database/signature.sql

USER 185
