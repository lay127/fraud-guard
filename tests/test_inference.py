from fastapi.testclient import TestClient

from conftest import carregar

inference = carregar("inference", "app")
client = TestClient(inference.app)

TX = {
    "transaction_id": "tx-1", "account_id": "acc-42", "amount": 250.0,
    "timestamp": "2026-12-04T10:00:00Z", "merchant": "Supermercado Central",
    "merchant_category": "mercado", "channel": "pos", "location": "Belo Horizonte-BR",
}


def test_modelo_deterministico():
    req = inference.PredictRequest(**TX)
    assert inference.mock_model(req) == inference.mock_model(req)


def test_valor_alto_nunca_e_aprovado():
    """Acima de 5000 o score recebe +0.45, então nunca cai na faixa de aprovação (< 0.40)."""
    for valor in (5000.01, 9000.0, 123456.0):
        decisao, score = inference.mock_model(inference.PredictRequest(**{**TX, "amount": valor}))
        assert score >= 0.45 and decisao != "aprovar"


def test_chave_de_cache_ignora_transaction_id():
    a = inference.build_cache_key(inference.PredictRequest(**TX))
    b = inference.build_cache_key(inference.PredictRequest(**{**TX, "transaction_id": "outro"}))
    assert a == b and a.startswith("predicao:")


def test_predict_responde_mesmo_sem_redis():
    """Degradação elegante (U03): com o cache fora do ar a predição continua."""
    resp = client.post("/predict", json=TX)
    assert resp.status_code == 200
    corpo = resp.json()
    assert corpo["decision"] in inference.LABELS
    assert corpo["cached"] is False


def test_payload_invalido_422():
    assert client.post("/predict", json={**TX, "amount": -1}).status_code == 422
