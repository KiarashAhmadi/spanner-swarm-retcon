# syntax=docker/dockerfile:1
# Build context: repository root (`docker build -f e2e/smoke_sink/Dockerfile .`).

FROM python:3.12-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    PORT=8080

COPY e2e/src/retcon_e2e/payment_server.py /app/payment_server.py
COPY e2e/smoke_sink/server.py /app/server.py

RUN useradd --system --uid 10001 nonroot
USER nonroot:nonroot

EXPOSE 8080
ENTRYPOINT ["python", "/app/server.py"]
