FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

WORKDIR /app

COPY src/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY src/bus_pipeline ./src/bus_pipeline
COPY src/database/signature.sql ./src/database/signature.sql
COPY src/database/warehouse.sql ./src/database/warehouse.sql

RUN useradd --system --uid 10001 appuser && chown -R appuser:appuser /app
USER appuser
