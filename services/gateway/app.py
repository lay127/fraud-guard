"""API Gateway: single entry point for synchronous predictions and batch ingestion."""

import asyncio
import logging
import os

from fastapi import FastAPI, HTTPException, Response
import httpx
from prometheus_client import Counter, Histogram, make_asgi_app
from pydantic import BaseModel, Field

INFERENCE_URL = os.getenv("INFERENCE_URL", "http://inference:8000")
TRANSACOES_URL = os.getenv("TRANSACOES_URL", "http://api:8000")
REQUEST_TIMEOUT_SECONDS = float(os.getenv("REQUEST_TIMEOUT_SECONDS", "2.0"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "2"))

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("gateway")

GATEWAY_REQUESTS = Counter(
    "gateway_requests_total", "Total requests handled by gateway.", ["route", "status"]
)
GATEWAY_LATENCY = Histogram(
    "gateway_request_latency_seconds", "Latency of gateway upstream calls.", ["route"]
)

app = FastAPI(title="FraudGuard - API Gateway", version="0.1.0")
app.mount("/metrics", make_asgi_app())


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


def fallback_decision(tx: TransactionInput) -> dict:
    """Regra simples de contingência caso o serviço de inferência falhe após retries."""
    if tx.amount <= 1000:
        decision, score = "aprovar", 0.25
    elif tx.amount <= 5000:
        decision, score = "revisar", 0.55
    else:
        decision, score = "bloquear", 0.85

    return {
        "transaction_id": tx.transaction_id,
        "decision": decision,
        "risk_score": score,
        "model_version": "fallback-rule-v1",
        "cached": False,
    }


@app.post("/api/v1/predict")
async def predict_transaction(tx: TransactionInput) -> dict:
    payload = tx.model_dump()
    last_error = None

    with GATEWAY_LATENCY.labels(route="/api/v1/predict").time():
        async with httpx.AsyncClient(timeout=REQUEST_TIMEOUT_SECONDS) as client:
            for attempt in range(1, MAX_RETRIES + 2):
                try:
                    resp = await client.post(f"{INFERENCE_URL}/predict", json=payload)
                    resp.raise_for_status()
                    GATEWAY_REQUESTS.labels(route="/api/v1/predict", status="200").inc()
                    return resp.json()
                except (httpx.RequestError, httpx.HTTPStatusError) as exc:
                    last_error = exc
                    log.warning(
                        "inference_call_failed attempt=%s tx=%s error=%s",
                        attempt,
                        tx.transaction_id,
                        exc,
                    )
                    if attempt <= MAX_RETRIES:
                        await asyncio.sleep(0.1 * attempt)

    log.error("inference_unavailable_using_fallback tx=%s error=%s", tx.transaction_id, last_error)
    GATEWAY_REQUESTS.labels(route="/api/v1/predict", status="fallback").inc()
    return fallback_decision(tx)


@app.post("/api/v1/lotes")
async def ingest_batch(batch: BatchInput) -> Response:
    payload = batch.model_dump()

    with GATEWAY_LATENCY.labels(route="/api/v1/lotes").time():
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                resp = await client.post(f"{TRANSACOES_URL}/lotes", json=payload)
                GATEWAY_REQUESTS.labels(route="/api/v1/lotes", status=str(resp.status_code)).inc()
                return Response(
                    content=resp.content,
                    status_code=resp.status_code,
                    media_type="application/json",
                )
        except httpx.RequestError as exc:
            GATEWAY_REQUESTS.labels(route="/api/v1/lotes", status="503").inc()
            raise HTTPException(status_code=503, detail=f"Batch API unavailable: {exc}")


@app.get("/healthz")
def healthz() -> dict:
    return {"status": "ok"}


@app.get("/readyz")
async def readyz() -> dict:
    try:
        async with httpx.AsyncClient(timeout=1.5) as client:
            resp = await client.get(f"{INFERENCE_URL}/healthz")
            resp.raise_for_status()
    except httpx.RequestError as exc:
        raise HTTPException(status_code=503, detail=f"Inference unreachable: {exc}")
    return {"status": "ready"}
