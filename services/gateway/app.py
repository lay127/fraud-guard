"""API Gateway: single entry point with JWT auth, Circuit Breaker, and OpenTelemetry."""

import asyncio
from datetime import datetime, timedelta, timezone
import logging
import os

from fastapi import Depends, FastAPI, HTTPException, Response, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
import httpx
import jwt
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from prometheus_client import Counter, Gauge, Histogram, make_asgi_app
import pybreaker
from pydantic import BaseModel, Field

INFERENCE_URL = os.getenv("INFERENCE_URL", "http://inference:8000")
TRANSACOES_URL = os.getenv("TRANSACOES_URL", "http://api:8000")
REQUEST_TIMEOUT_SECONDS = float(os.getenv("REQUEST_TIMEOUT_SECONDS", "2.0"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "2"))

JWT_SECRET = os.getenv("JWT_SECRET", "dev-secret-change-me")
JWT_ALGORITHM = "HS256"
JWT_EXPIRES_MINUTES = int(os.getenv("JWT_EXPIRES_MINUTES", "60"))

CB_FAIL_MAX = int(os.getenv("CB_FAIL_MAX", "3"))
CB_RESET_TIMEOUT = int(os.getenv("CB_RESET_TIMEOUT", "15"))

OTEL_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://jaeger:4318")

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("gateway")

# --- OpenTelemetry Setup ---
resource = Resource.create({"service.name": "gateway"})
provider = TracerProvider(resource=resource)
provider.add_span_processor(
    BatchSpanProcessor(OTLPSpanExporter(endpoint=f"{OTEL_ENDPOINT}/v1/traces"))
)
trace.set_tracer_provider(provider)
HTTPXClientInstrumentor().instrument()

# --- Prometheus Metrics ---
GATEWAY_REQUESTS = Counter(
    "gateway_requests_total", "Total requests handled by gateway.", ["route", "status"]
)
GATEWAY_LATENCY = Histogram(
    "gateway_request_latency_seconds", "Latency of gateway upstream calls.", ["route"]
)
CB_STATE_GAUGE = Gauge(
    "gateway_circuit_breaker_open", "1 if inference circuit breaker is open, 0 otherwise."
)


# --- Circuit Breaker Setup ---
class MetricsListener(pybreaker.CircuitBreakerListener):
    def state_change(self, cb, old_state, new_state):
        log.warning("circuit_breaker_state_change from=%s to=%s", old_state.name, new_state.name)
        CB_STATE_GAUGE.set(1 if new_state.name == "open" else 0)


inference_breaker = pybreaker.CircuitBreaker(
    fail_max=CB_FAIL_MAX,
    reset_timeout=CB_RESET_TIMEOUT,
    listeners=[MetricsListener()],
    name="inference-breaker",
)

app = FastAPI(title="FraudGuard - API Gateway", version="0.1.0")
FastAPIInstrumentor.instrument_app(app)
app.mount("/metrics", make_asgi_app())

security = HTTPBearer(auto_error=False)


# --- Models ---
class TokenRequest(BaseModel):
    client_id: str = Field(default="tester", min_length=1)
    role: str = Field(default="analyst")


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


# --- Auth Dependency ---
def verify_jwt(
    credentials: HTTPAuthorizationCredentials | None = Depends(security),
) -> dict:
    if credentials is None or credentials.scheme.lower() != "bearer":
        GATEWAY_REQUESTS.labels(route="auth", status="401").inc()
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing or invalid Authorization header",
            headers={"WWW-Authenticate": "Bearer"},
        )
    try:
        payload = jwt.decode(credentials.credentials, JWT_SECRET, algorithms=[JWT_ALGORITHM])
        return payload
    except jwt.PyJWTError as exc:
        GATEWAY_REQUESTS.labels(route="auth", status="401").inc()
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=f"Invalid or expired token: {exc}",
            headers={"WWW-Authenticate": "Bearer"},
        )


def fallback_decision(tx: TransactionInput) -> dict:
    """Regra simples de contingência caso o serviço de inferência falhe ou o circuito abra."""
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


@app.post("/api/v1/auth/token")
def issue_test_token(req: TokenRequest = TokenRequest()) -> dict:
    """Emite um JWT de teste assinado com JWT_SECRET."""
    now = datetime.now(timezone.utc)
    payload = {
        "sub": req.client_id,
        "role": req.role,
        "iat": now,
        "exp": now + timedelta(minutes=JWT_EXPIRES_MINUTES),
    }
    token = jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)
    return {
        "access_token": token,
        "token_type": "bearer",
        "expires_in": JWT_EXPIRES_MINUTES * 60,
    }


async def _call_inference_with_retries(payload: dict, tx_id: str) -> dict:
    last_error: Exception | None = None
    async with httpx.AsyncClient(timeout=REQUEST_TIMEOUT_SECONDS) as client:
        for attempt in range(1, MAX_RETRIES + 2):
            try:
                resp = await client.post(f"{INFERENCE_URL}/predict", json=payload)
                resp.raise_for_status()
                return resp.json()
            except (httpx.RequestError, httpx.HTTPStatusError) as exc:
                last_error = exc
                log.warning(
                    "inference_call_failed attempt=%s tx=%s error=%s",
                    attempt,
                    tx_id,
                    exc,
                )
                if attempt <= MAX_RETRIES:
                    await asyncio.sleep(0.1 * attempt)
    assert last_error is not None
    raise last_error


@app.post("/api/v1/predict")
async def predict_transaction(
    tx: TransactionInput,
    _user: dict = Depends(verify_jwt),
) -> dict:
    payload = tx.model_dump()

    with GATEWAY_LATENCY.labels(route="/api/v1/predict").time():
        try:
            with inference_breaker.calling():
                result = await _call_inference_with_retries(payload, tx.transaction_id)
            GATEWAY_REQUESTS.labels(route="/api/v1/predict", status="200").inc()
            return result
        except pybreaker.CircuitBreakerError:
            log.error("circuit_breaker_open_fast_fallback tx=%s", tx.transaction_id)
            GATEWAY_REQUESTS.labels(route="/api/v1/predict", status="circuit_open").inc()
            return fallback_decision(tx)
        except Exception as exc:
            log.error("inference_unavailable_using_fallback tx=%s error=%s", tx.transaction_id, exc)
            GATEWAY_REQUESTS.labels(route="/api/v1/predict", status="fallback").inc()
            return fallback_decision(tx)


@app.post("/api/v1/lotes")
async def ingest_batch(
    batch: BatchInput,
    _user: dict = Depends(verify_jwt),
) -> Response:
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
