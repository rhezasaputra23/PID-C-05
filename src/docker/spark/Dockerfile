FROM apache/spark:4.3.0-scala2.13-java25-python3-ubuntu

USER root
RUN python3 -m pip install --no-cache-dir --target /opt/pidc05-python-packages \
    "pymongo==4.18.3" \
    "psycopg[binary]==3.3.9"
ENV PYTHONPATH=/opt/pidc05-python-packages
COPY src/bus_pipeline/streaming.py /opt/app/streaming.py
COPY src/data/routes /opt/app/routes
RUN mkdir -p /opt/spark/checkpoints && chown -R 185:0 /opt/spark/checkpoints
USER 185
