"""Inference service: serves a deterministic mock model over HTTP.

Starter kit for the SDCN integrative project (adapted for FraudGuard).
"""

import hashlib
import json
import logging
import os
import time

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

from fastapi import FastAPI, HTTPException
from prometheus_client import Counter, Histogram, make_asgi_app
from pydantic import BaseModel, Field
import redis

MODEL_VERSION = os.getenv("MODEL_VERSION", "mock-1.0.0")
CPU_WORK_MS = int(os.getenv("CPU_WORK_MS", "20"))
LABELS = ("aprovar", "revisar", "bloquear")

# Configuração do Redis (suporta REDIS_URL ou variáveis separadas)
REDIS_URL = os.getenv("REDIS_URL")
REDIS_HOST = os.getenv("REDIS_HOST", "cache")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_PASSWORD = os.getenv("REDIS_PASSWORD", "")
CACHE_TTL_SECONDS = int(os.getenv("CACHE_TTL_SECONDS", "300"))

if REDIS_URL:
    redis_client = redis.from_url(REDIS_URL, decode_responses=True)
else:
    redis_client = redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        password=REDIS_PASSWORD or None,
        decode_responses=True,
    )

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("inference")

PREDICTIONS = Counter(
    "predictions_total", "Predictions served, by label.", ["label"]
)
LATENCY = Histogram(
    "prediction_latency_seconds", "Time spent computing one prediction."
)

OTEL_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://jaeger:4318")
resource = Resource.create({"service.name": "inference"})
provider = TracerProvider(resource=resource)
provider.add_span_processor(
    BatchSpanProcessor(OTLPSpanExporter(endpoint=f"{OTEL_ENDPOINT}/v1/traces"))
)
trace.set_tracer_provider(provider)

app = FastAPI(title="inference", version=MODEL_VERSION)
FastAPIInstrumentor.instrument_app(app)
app.mount("/metrics", make_asgi_app())


class PredictRequest(BaseModel):
    transaction_id: str = Field(min_length=1)
    account_id: str = Field(min_length=1)
    amount: float = Field(gt=0)
    timestamp: str
    merchant: str = Field(min_length=1)
    merchant_category: str = Field(min_length=1)
    channel: str = Field(min_length=1)
    location: str = Field(min_length=1)


class PredictResponse(BaseModel):
    transaction_id: str
    decision: str
    risk_score: float
    model_version: str
    cached: bool


def burn_cpu(milliseconds: int) -> None:
    deadline = time.perf_counter() + milliseconds / 1000
    while time.perf_counter() < deadline:
        pass


def build_cache_key(request: PredictRequest) -> str:
    """Hash determinístico dos atributos da transação (sem transaction_id)
    para reaproveitar cache em transações idênticas."""
    canonical = json.dumps(
        {
            "account_id": request.account_id,
            "amount": request.amount,
            "merchant": request.merchant,
            "merchant_category": request.merchant_category,
            "channel": request.channel,
            "location": request.location,
        },
        sort_keys=True,
    )
    digest = hashlib.sha256(canonical.encode()).hexdigest()
    return f"predicao:{digest}"


def mock_model(request: PredictRequest) -> tuple[str, float]:
    """Same input, same output: required to reason about caching."""
    canonical = f"{request.account_id}:{request.amount}:{request.merchant_category}:{request.channel}:{request.location}"
    digest = hashlib.sha256(canonical.encode()).digest()
    score = round(digest[0] / 255, 4)

    if request.amount > 5000:
        score = min(0.99, round(score + 0.45, 4))

    if score < 0.40:
        decision = "aprovar"
    elif score <= 0.75:
        decision = "revisar"
    else:
        decision = "bloquear"

    return decision, score


@app.post("/predict", response_model=PredictResponse)
def predict(request: PredictRequest) -> PredictResponse:
    cache_key = build_cache_key(request)

    try:
        cached_value = redis_client.get(cache_key)
        if cached_value:
            data = json.loads(cached_value)
            PREDICTIONS.labels(label=data["decision"]).inc()
            log.info("prediction_cache_hit tx=%s decision=%s", request.transaction_id, data["decision"])
            return PredictResponse(
                transaction_id=request.transaction_id,
                decision=data["decision"],
                risk_score=data["risk_score"],
                model_version=data["model_version"],
                cached=True,
            )
    except redis.RedisError as exc:
        log.warning("redis_get_failed error=%s", exc)

    with LATENCY.time():
        burn_cpu(CPU_WORK_MS)
        decision, score = mock_model(request)

    try:
        redis_client.setex(
            cache_key,
            CACHE_TTL_SECONDS,
            json.dumps(
                {
                    "decision": decision,
                    "risk_score": score,
                    "model_version": MODEL_VERSION,
                }
            ),
        )
    except redis.RedisError as exc:
        log.warning("redis_set_failed error=%s", exc)

    PREDICTIONS.labels(label=decision).inc()
    log.info("prediction tx=%s decision=%s score=%s", request.transaction_id, decision, score)
    return PredictResponse(
        transaction_id=request.transaction_id,
        decision=decision,
        risk_score=score,
        model_version=MODEL_VERSION,
        cached=False,
    )


@app.get("/healthz")
def healthz() -> dict:
    """Liveness: the process is up."""
    return {"status": "ok"}


@app.get("/readyz")
def readyz() -> dict:
    """Readiness: able to serve traffic (requires Redis reachable)."""
    try:
        redis_client.ping()
    except redis.RedisError as exc:
        raise HTTPException(status_code=503, detail=f"Redis unavailable: {exc}")
    return {"status": "ready", "model_version": MODEL_VERSION}
