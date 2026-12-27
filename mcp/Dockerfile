# syntax=docker/dockerfile:1

FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PORT=8080 \
    HOST=0.0.0.0 \
    RETCON_MCP_TRANSPORT=http

WORKDIR /app

COPY sdk /app/sdk
COPY mcp /app/mcp

RUN pip install --no-cache-dir /app/sdk /app/mcp && \
    useradd --create-home --uid 10001 nonroot

USER nonroot:nonroot
EXPOSE 8080

ENTRYPOINT ["retcon-mcp"]
