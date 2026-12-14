from conftest import carregar

gateway = carregar("gateway", "app")

TX = {
    "transaction_id": "tx-1", "account_id": "acc-42", "amount": 250.0,
    "timestamp": "2026-12-04T10:00:00Z", "merchant": "Loja", "merchant_category": "mercado",
    "channel": "pos", "location": "BH",
}


def test_fallback_aprova_valor_baixo():
    r = gateway.fallback_decision(gateway.TransactionInput(**TX))
    assert r["decision"] == "aprovar" and r["model_version"] == "fallback-rule-v1"


def test_fallback_nao_aprova_valor_alto():
    r = gateway.fallback_decision(gateway.TransactionInput(**{**TX, "amount": 20000.0}))
    assert r["decision"] != "aprovar"


def test_predict_sem_token_retorna_401():
    from fastapi.testclient import TestClient

    r = TestClient(gateway.app).post("/api/v1/predict", json=TX)
    assert r.status_code == 401


def test_token_emitido_e_aceito():
    from fastapi.testclient import TestClient

    cliente = TestClient(gateway.app)
    token = cliente.post("/api/v1/auth/token", json={"client_id": "ci"}).json()["access_token"]
    claims = gateway.verify_jwt(
        gateway.HTTPAuthorizationCredentials(scheme="Bearer", credentials=token)
    )
    assert claims["sub"] == "ci"
