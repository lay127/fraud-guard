FROM python:3.12.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY worker.py .

RUN useradd --uid 10001 --no-create-home app
USER 10001

# Sem HTTP: o healthcheck do Compose confere o arquivo de heartbeat.
CMD ["python", "worker.py"]
