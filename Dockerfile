FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN groupadd --system sentinel && useradd --system --gid sentinel --create-home sentinel

WORKDIR /app

COPY sentinel.py ./
COPY sentinel_core ./sentinel_core
COPY config.example.json ./
COPY configs ./configs
COPY tests ./tests

RUN mkdir -p /app/.sentinel_state && chown -R sentinel:sentinel /app

USER sentinel

EXPOSE 8799

CMD ["python", "sentinel.py", "server", "--config", "/app/config.example.json", "--host", "0.0.0.0", "--port", "8799"]
