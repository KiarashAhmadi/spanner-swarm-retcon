# syntax=docker/dockerfile:1

FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PORT=8080 \
    HOST=0.0.0.0

WORKDIR /app

COPY sdk /app/sdk
COPY demo /app/demo
COPY schema /app/schema

RUN pip install --no-cache-dir /app/sdk /app/demo && \
    useradd --create-home --uid 10001 nonroot

USER nonroot:nonroot
EXPOSE 8080

ENTRYPOINT ["retcon-portal-controller"]
