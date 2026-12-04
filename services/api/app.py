"""Serviço de Transações: recebe lotes, registra no db_transacoes e publica no Kafka.

Fluxo assíncrono:  gateway -> POST /lotes -> (db_transacoes + tópico Kafka) -> worker.

Garantias:
- O lote só é confirmado (202) depois de gravado no banco E publicado no Kafka.
- Idempotente por lote_id: reenviar um lote já publicado não duplica nada; reenviar um
  lote que ficou gravado mas não foi publicado (Kafka fora do ar) tenta publicar de novo.
"""

import asyncio
import json
import logging
import os
from contextlib import asynccontextmanager

import asyncpg
from aiokafka import AIOKafkaProducer
from fastapi import FastAPI, HTTPException, Response
from prometheus_client import Counter, make_asgi_app
from pydantic import BaseModel, Field

DATABASE_URL = os.environ["DATABASE_URL"]
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC_LOTES = os.getenv("KAFKA_TOPIC_LOTES", "transacoes.lote")
STARTUP_RETRIES = int(os.getenv("STARTUP_RETRIES", "30"))
# Menor que o timeout de 5 s do gateway para /lotes: a API responde 503 por conta própria.
KAFKA_SEND_TIMEOUT_SECONDS = float(os.getenv("KAFKA_SEND_TIMEOUT_SECONDS", "4.0"))

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("api")

LOTES = Counter("api_lotes_total", "Lotes recebidos, por resultado.", ["resultado"])

DDL = """
CREATE TABLE IF NOT EXISTS lotes (
    lote_id      TEXT PRIMARY KEY,
    total        INTEGER NOT NULL,
    status       TEXT NOT NULL DEFAULT 'recebido',   -- recebido | publicado
    recebido_em  TIMESTAMPTZ NOT NULL DEFAULT now(),
    publicado_em TIMESTAMPTZ
);
CREATE TABLE IF NOT EXISTS transacoes (
    lote_id           TEXT NOT NULL REFERENCES lotes (lote_id),
    transaction_id    TEXT NOT NULL,
    account_id        TEXT NOT NULL,
    amount            NUMERIC(14, 2) NOT NULL,
    ocorrida_em       TEXT NOT NULL,
    merchant          TEXT NOT NULL,
    merchant_category TEXT NOT NULL,
    channel           TEXT NOT NULL,
    location          TEXT NOT NULL,
    recebida_em       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (lote_id, transaction_id)
);
"""


class TransactionInput(BaseModel):
    transaction_id: str = Field(min_length=1)
    account_id: str = Field(min_length=1)
    amount: float = Field(gt=0)
    timestamp: str
    merchant: str = Field(min_length=1)
    merchant_category: str = Field(min_length=1)
    channel: str = Field(min_length=1)
    location: str = Field(min_length=1)


class BatchInput(BaseModel):
    lote_id: str = Field(min_length=1)
    transacoes: list[TransactionInput] = Field(min_length=1)


async def retry(what: str, factory):
    """Espera a dependência ficar disponível (o compose já ordena, isto é só reforço)."""
    for attempt in range(1, STARTUP_RETRIES + 1):
        try:
            return await factory()
        except Exception as exc:  # noqa: BLE001
            log.warning("%s indisponível (%s/%s): %s", what, attempt, STARTUP_RETRIES, exc)
            await asyncio.sleep(2)
    raise RuntimeError(f"{what} não ficou disponível")


async def _start_producer() -> AIOKafkaProducer:
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        acks="all",
        enable_idempotence=True,
        request_timeout_ms=10000,
    )
    try:
        await producer.start()
    except Exception:
        await producer.stop()
        raise
    return producer


async def _open_pool() -> asyncpg.Pool:
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
    async with pool.acquire() as conn:
        await conn.execute(DDL)
    return pool


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = await retry("PostgreSQL", _open_pool)
    app.state.producer = await retry("Kafka", _start_producer)
    log.info("api pronta: topic=%s broker=%s", KAFKA_TOPIC_LOTES, KAFKA_BOOTSTRAP_SERVERS)
    yield
    await app.state.producer.stop()
    await app.state.pool.close()


app = FastAPI(title="FraudGuard - Serviço de Transações", version="0.1.0", lifespan=lifespan)
app.mount("/metrics", make_asgi_app())


@app.post("/lotes")
async def receber_lote(batch: BatchInput) -> Response:
    pool: asyncpg.Pool = app.state.pool
    producer: AIOKafkaProducer = app.state.producer
    total = len(batch.transacoes)

    # 1) Grava o lote e as transações (uma transação de banco só).
    async with pool.acquire() as conn:
        async with conn.transaction():
            novo = await conn.fetchval(
                "INSERT INTO lotes (lote_id, total) VALUES ($1, $2) "
                "ON CONFLICT (lote_id) DO NOTHING RETURNING lote_id",
                batch.lote_id,
                total,
            )
            if novo is not None:
                await conn.executemany(
                    "INSERT INTO transacoes (lote_id, transaction_id, account_id, amount, "
                    "ocorrida_em, merchant, merchant_category, channel, location) "
                    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) "
                    "ON CONFLICT DO NOTHING",
                    [
                        (
                            batch.lote_id,
                            t.transaction_id,
                            t.account_id,
                            t.amount,
                            t.timestamp,
                            t.merchant,
                            t.merchant_category,
                            t.channel,
                            t.location,
                        )
                        for t in batch.transacoes
                    ],
                )
                status_atual = "recebido"
            else:
                status_atual = await conn.fetchval(
                    "SELECT status FROM lotes WHERE lote_id = $1", batch.lote_id
                )

    if status_atual == "publicado":
        LOTES.labels(resultado="duplicado").inc()
        log.info("lote_duplicado lote=%s", batch.lote_id)
        return Response(
            content=json.dumps({"lote_id": batch.lote_id, "total": total, "status": "ja_recebido"}),
            status_code=200,
            media_type="application/json",
        )

    # 2) Publica no Kafka (chave = lote_id: mesmo lote, mesma partição).
    try:
        await asyncio.wait_for(
            producer.send_and_wait(
                KAFKA_TOPIC_LOTES,
                value=json.dumps(batch.model_dump()).encode(),
                key=batch.lote_id.encode(),
            ),
            timeout=KAFKA_SEND_TIMEOUT_SECONDS,
        )
    except Exception as exc:  # noqa: BLE001
        LOTES.labels(resultado="falha_publicacao").inc()
        log.error("falha_publicar lote=%s erro=%r", batch.lote_id, exc)
        raise HTTPException(
            status_code=503,
            detail="Lote gravado, mas o broker está indisponível. Reenvie o mesmo lote_id.",
        )

    # 3) Marca como publicado.
    async with pool.acquire() as conn:
        await conn.execute(
            "UPDATE lotes SET status = 'publicado', publicado_em = now() WHERE lote_id = $1",
            batch.lote_id,
        )

    LOTES.labels(resultado="publicado").inc()
    log.info("lote_publicado lote=%s total=%s", batch.lote_id, total)
    return Response(
        content=json.dumps({"lote_id": batch.lote_id, "total": total, "status": "publicado"}),
        status_code=202,
        media_type="application/json",
    )


@app.get("/healthz")
def healthz() -> dict:
    return {"status": "ok"}


@app.get("/readyz")
async def readyz() -> dict:
    try:
        async with app.state.pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=503, detail=f"PostgreSQL indisponível: {exc}")
    return {"status": "ready"}
