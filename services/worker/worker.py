"""Worker de Fraude: consome lotes do Kafka, pede o score à inferência e grava no db_predicoes.

Garantias:
- Consumer group (KAFKA_CONSUMER_GROUP): várias réplicas dividem as partições do tópico.
- Commit manual: o offset só avança depois de gravar no banco (e na DLQ, se houver falha).
  Se o worker cair no meio, o lote é reprocessado; a gravação é idempotente (upsert).
- Cada transação tem retry com backoff na inferência. O que falhar depois dos retries
  (e as mensagens inválidas) vai para a DLQ; o worker segue para o próximo lote.
- Heartbeat em arquivo (HEARTBEAT_FILE) para o healthcheck do Compose.
- Métricas Prometheus em :WORKER_METRICS_PORT/metrics (padrão 9100).
- Coordenação (coordenacao.py): só a réplica líder (pg_advisory_lock) roda a agregação periódica.
"""

import asyncio
import json
import os
import signal
import time
from pathlib import Path

import asyncpg
import httpx
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from prometheus_client import Counter, Histogram, start_http_server

from coordenacao import coordenacao_loop
from jsonlog import setup_logging

DATABASE_URL = os.environ["DATABASE_URL"]
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC_LOTES = os.getenv("KAFKA_TOPIC_LOTES", "transacoes.lote")
TOPIC_DLQ = os.getenv("KAFKA_TOPIC_DLQ", "transacoes.lote.dlq")
CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "worker-fraude")
INFERENCE_URL = os.getenv("INFERENCE_URL", "http://inference:8000")
INFERENCE_TIMEOUT_SECONDS = float(os.getenv("INFERENCE_TIMEOUT_SECONDS", "3.0"))
INFERENCE_MAX_RETRIES = int(os.getenv("INFERENCE_MAX_RETRIES", "3"))
CONCURRENCY = int(os.getenv("WORKER_CONCURRENCY", "8"))
HEARTBEAT_FILE = Path(os.getenv("HEARTBEAT_FILE", "/tmp/worker-alive"))
STARTUP_RETRIES = int(os.getenv("STARTUP_RETRIES", "30"))
METRICS_PORT = int(os.getenv("WORKER_METRICS_PORT", "9100"))
COORDENACAO_ATIVA = os.getenv("AGREGACAO_ATIVA", "true").lower() == "true"

log = setup_logging("worker")

LOTES = Counter("worker_lotes_total", "Lotes processados, por status.", ["status"])
TRANSACOES = Counter("worker_transacoes_total", "Transações processadas, por resultado.", ["resultado"])
DLQ = Counter("worker_dlq_total", "Mensagens enviadas para a DLQ, por motivo.", ["motivo"])
RETRIES = Counter("worker_inferencia_retries_total", "Novas tentativas de chamada à inferência.")
LOTE_DURACAO = Histogram(
    "worker_lote_duracao_seconds", "Tempo para processar um lote (inferência + banco).",
    buckets=(0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30),
)

DDL = """
CREATE TABLE IF NOT EXISTS predicoes (
    lote_id        TEXT NOT NULL,
    transaction_id TEXT NOT NULL,
    account_id     TEXT,
    amount         NUMERIC(14, 2),
    decision       TEXT NOT NULL,
    risk_score     DOUBLE PRECISION NOT NULL,
    model_version  TEXT NOT NULL,
    cached         BOOLEAN NOT NULL,
    processado_em  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (lote_id, transaction_id)
);
CREATE TABLE IF NOT EXISTS lotes_processados (
    lote_id         TEXT PRIMARY KEY,
    total           INTEGER NOT NULL,
    sucesso         INTEGER NOT NULL,
    falhas          INTEGER NOT NULL,
    status          TEXT NOT NULL,            -- concluido | parcial
    kafka_partition INTEGER,
    kafka_offset    BIGINT,
    processado_em   TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""

UPSERT_PREDICAO = """
INSERT INTO predicoes (lote_id, transaction_id, account_id, amount, decision,
                       risk_score, model_version, cached)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
ON CONFLICT (lote_id, transaction_id) DO UPDATE SET
    decision = EXCLUDED.decision,
    risk_score = EXCLUDED.risk_score,
    model_version = EXCLUDED.model_version,
    cached = EXCLUDED.cached,
    processado_em = now()
"""

UPSERT_LOTE = """
INSERT INTO lotes_processados (lote_id, total, sucesso, falhas, status,
                               kafka_partition, kafka_offset)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (lote_id) DO UPDATE SET
    total = GREATEST(lotes_processados.total, EXCLUDED.total),
    sucesso = EXCLUDED.sucesso,
    falhas = GREATEST(lotes_processados.total, EXCLUDED.total) - EXCLUDED.sucesso,
    status = CASE WHEN GREATEST(lotes_processados.total, EXCLUDED.total) = EXCLUDED.sucesso
                  THEN 'concluido' ELSE 'parcial' END,
    kafka_partition = EXCLUDED.kafka_partition,
    kafka_offset = EXCLUDED.kafka_offset,
    processado_em = now()
"""


class PermanentError(Exception):
    """Erro que não adianta repetir (ex.: 4xx da inferência)."""


async def retry_startup(what: str, factory, stop: asyncio.Event):
    for attempt in range(1, STARTUP_RETRIES + 1):
        if stop.is_set():
            raise SystemExit(0)
        try:
            return await factory()
        except Exception as exc:  # noqa: BLE001
            log.warning("%s indisponível (%s/%s): %s", what, attempt, STARTUP_RETRIES, exc)
            await asyncio.sleep(2)
    raise RuntimeError(f"{what} não ficou disponível")


async def heartbeat_loop(stop: asyncio.Event) -> None:
    while not stop.is_set():
        try:
            HEARTBEAT_FILE.touch()
        except OSError as exc:
            log.warning("não consegui atualizar o heartbeat: %s", exc)
        try:
            await asyncio.wait_for(stop.wait(), timeout=5)
        except asyncio.TimeoutError:
            pass


async def predict(client: httpx.AsyncClient, tx: dict) -> dict:
    """Chama a inferência com retry/backoff exponencial."""
    last_error = "desconhecido"
    for attempt in range(1, INFERENCE_MAX_RETRIES + 2):
        try:
            resp = await client.post(f"{INFERENCE_URL}/predict", json=tx)
            if 400 <= resp.status_code < 500:
                raise PermanentError(f"inferência recusou ({resp.status_code}): {resp.text[:200]}")
            resp.raise_for_status()
            return resp.json()
        except PermanentError:
            raise
        except (httpx.RequestError, httpx.HTTPStatusError) as exc:
            last_error = repr(exc)
            log.warning(
                "inferencia_falhou tx=%s tentativa=%s/%s erro=%s",
                tx.get("transaction_id"), attempt, INFERENCE_MAX_RETRIES + 1, last_error,
            )
            if attempt <= INFERENCE_MAX_RETRIES:
                RETRIES.inc()
                await asyncio.sleep(0.2 * 2 ** (attempt - 1))
    raise RuntimeError(f"inferência indisponível após retries: {last_error}")


async def save_results(pool: asyncpg.Pool, lote_id: str, total: int, rows: list, msg) -> None:
    """Grava predições + resumo do lote numa transação (com retry curto)."""
    for attempt in range(1, 6):
        try:
            async with pool.acquire() as conn:
                async with conn.transaction():
                    if rows:
                        await conn.executemany(UPSERT_PREDICAO, rows)
                    sucesso = await conn.fetchval(
                        "SELECT count(*) FROM predicoes WHERE lote_id = $1", lote_id
                    )
                    await conn.execute(
                        UPSERT_LOTE, lote_id, total, sucesso, total - sucesso,
                        "concluido" if sucesso >= total else "parcial",
                        msg.partition, msg.offset,
                    )
            return
        except (asyncpg.PostgresConnectionError, OSError) as exc:
            log.warning("banco indisponível ao gravar lote=%s (%s/5): %s", lote_id, attempt, exc)
            await asyncio.sleep(1.5 * attempt)
    raise RuntimeError(f"não foi possível gravar o lote {lote_id} no banco")


async def send_dlq(producer: AIOKafkaProducer, key: str, value: dict) -> None:
    await producer.send_and_wait(
        TOPIC_DLQ, value=json.dumps(value).encode(), key=key.encode()
    )


async def process_message(msg, pool, http, producer) -> None:
    origem = {"topic": msg.topic, "partition": msg.partition, "offset": msg.offset}

    try:
        lote = json.loads(msg.value)
        lote_id = lote["lote_id"]
        transacoes = lote["transacoes"]
        if not isinstance(lote_id, str) or not isinstance(transacoes, list) or not transacoes:
            raise ValueError("lote_id/transacoes inválidos")
    except (ValueError, KeyError, TypeError) as exc:
        log.error("mensagem_invalida origem=%s erro=%s -> DLQ", origem, exc)
        LOTES.labels(status="invalido").inc()
        DLQ.labels(motivo="mensagem_invalida").inc()
        await send_dlq(
            producer,
            (msg.key or b"sem-chave").decode(errors="replace"),
            {"erro": "mensagem_invalida", "detalhe": str(exc), "origem": origem,
             "bruto": msg.value.decode(errors="replace")},
        )
        return

    inicio = time.perf_counter()
    sem = asyncio.Semaphore(CONCURRENCY)

    async def one(tx: dict):
        async with sem:
            try:
                return tx, await predict(http, tx), None
            except Exception as exc:  # noqa: BLE001
                return tx, None, str(exc)

    resultados = await asyncio.gather(*(one(tx) for tx in transacoes))

    rows, falhas = [], []
    for tx, pred, erro in resultados:
        if pred is None:
            falhas.append((tx, erro))
        else:
            rows.append((
                lote_id, tx["transaction_id"], tx.get("account_id"), tx.get("amount"),
                pred["decision"], pred["risk_score"], pred["model_version"], pred["cached"],
            ))

    await save_results(pool, lote_id, len(transacoes), rows, msg)
    LOTE_DURACAO.observe(time.perf_counter() - inicio)
    TRANSACOES.labels(resultado="ok").inc(len(rows))
    TRANSACOES.labels(resultado="falha").inc(len(falhas))

    if falhas:
        LOTES.labels(status="parcial").inc()
        DLQ.labels(motivo="falha_inferencia").inc()
        # DLQ no mesmo formato de um lote (reprocessável): só as transações que falharam.
        await send_dlq(producer, lote_id, {
            "lote_id": lote_id,
            "transacoes": [tx for tx, _ in falhas],
            "dlq": {"erro": "falha_inferencia", "origem": origem,
                    "detalhes": [{"transaction_id": tx.get("transaction_id"), "erro": e}
                                 for tx, e in falhas]},
        })
        log.error("lote_parcial lote=%s sucesso=%s falhas=%s -> DLQ",
                  lote_id, len(rows), len(falhas))
    else:
        LOTES.labels(status="concluido").inc()
        log.info("lote_concluido lote=%s transacoes=%s partition=%s offset=%s",
                 lote_id, len(rows), msg.partition, msg.offset)


async def main() -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    start_http_server(METRICS_PORT)
    hb = asyncio.create_task(heartbeat_loop(stop))

    async def open_pool():
        pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=4)
        async with pool.acquire() as conn:
            await conn.execute(DDL)
        return pool

    async def start_producer():
        p = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, acks="all",
                             enable_idempotence=True)
        try:
            await p.start()
        except Exception:
            await p.stop()
            raise
        return p

    async def start_consumer():
        c = AIOKafkaConsumer(
            TOPIC_LOTES,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=CONSUMER_GROUP,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            max_poll_interval_ms=300000,
        )
        try:
            await c.start()
        except Exception:
            await c.stop()
            raise
        return c

    pool = await retry_startup("PostgreSQL", open_pool, stop)
    producer = await retry_startup("Kafka (producer)", start_producer, stop)
    consumer = await retry_startup("Kafka (consumer)", start_consumer, stop)
    log.info("worker pronto: grupo=%s topico=%s dlq=%s inferencia=%s metricas=:%s",
             CONSUMER_GROUP, TOPIC_LOTES, TOPIC_DLQ, INFERENCE_URL, METRICS_PORT)
    coord = (asyncio.create_task(coordenacao_loop(DATABASE_URL, stop))
             if COORDENACAO_ATIVA else None)

    try:
        async with httpx.AsyncClient(timeout=INFERENCE_TIMEOUT_SECONDS) as http:
            while not stop.is_set():
                batch = await consumer.getmany(timeout_ms=1000, max_records=5)
                for tp, messages in batch.items():
                    for msg in messages:
                        await process_message(msg, pool, http, producer)
                        # commit por mensagem: só avança depois de gravar tudo
                        await consumer.commit({TopicPartition(msg.topic, msg.partition): msg.offset + 1})
    finally:
        log.info("encerrando worker")
        stop.set()
        await hb
        if coord is not None:
            await coord
        await consumer.stop()
        await producer.stop()
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
