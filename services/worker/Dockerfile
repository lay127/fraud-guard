FROM python:3.12.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY *.py ./

RUN useradd --uid 10001 --no-create-home app
USER 10001

# Sem API HTTP: o healthcheck confere o arquivo de heartbeat.
# Métricas Prometheus em :9100/metrics.
EXPOSE 9100
CMD ["python", "worker.py"]
