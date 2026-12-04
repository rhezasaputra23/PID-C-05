FROM apache/spark:4.3.0-scala2.13-java25-python3-ubuntu

USER root
RUN python3 -m pip install --no-cache-dir --break-system-packages \
    "pymongo==4.20.2" \
    "psycopg[binary]==3.3.9"

COPY src/bus_pipeline/streaming.py /opt/app/streaming.py

USER 185
