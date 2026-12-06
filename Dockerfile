FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

WORKDIR /app

COPY requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY src ./src
COPY database/signature.sql ./database/signature.sql
COPY database/warehouse.sql ./database/warehouse.sql

RUN useradd --system --uid 10001 appuser && chown -R appuser:appuser /app
USER appuser
