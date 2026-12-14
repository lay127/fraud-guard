"""Gerador de carga para o FraudGuard (somente biblioteca padrão).

Dois modos, ambos passando pelo gateway:
  lotes    (padrão)  POST /api/v1/lotes    -> fluxo assíncrono (API -> Kafka -> worker -> banco)
  predict            POST /api/v1/predict  -> fluxo síncrono (gateway -> inferência)

Exemplos:
    python tools/loadgen_lotes.py --lotes 50 --tamanho 20
    python tools/loadgen_lotes.py --modo predict --total 500 --concurrency 16
    python tools/loadgen_lotes.py --url http://localhost:8080 --prefixo demo

Os lote_id gerados são "<prefixo>-<n>"; use o prefixo para conferir no banco:
    select count(*) from predicoes where lote_id like 'demo-%';
(o tools/loadgen.py original do starter kit manda {"text": ...}, formato que a
inferência adaptada do FraudGuard não aceita mais).
"""

import argparse
import json
import random
import statistics
import threading
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor

MERCHANTS = [
    ("Supermercado Central", "mercado"),
    ("Farmácia Saúde", "farmacia"),
    ("Loja Eletro Max", "eletronicos"),
    ("Posto Ipiranga", "combustivel"),
    ("Cassino Online XYZ", "apostas"),
    ("Restaurante Sabor", "restaurante"),
]
CHANNELS = ["pos", "ecommerce", "app", "atm"]
LOCATIONS = ["Belo Horizonte-BR", "São Paulo-BR", "Rio de Janeiro-BR", "Miami-US", "Lisboa-PT"]


def make_tx(unique_accounts: int) -> dict:
    merchant, category = random.choice(MERCHANTS)
    amount = random.choice([random.uniform(5, 400), random.uniform(500, 3000), random.uniform(5500, 9000)])
    return {
        "transaction_id": f"tx-{uuid.uuid4().hex[:12]}",
        "account_id": f"acc-{random.randrange(unique_accounts):04d}",
        "amount": round(amount, 2),
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "merchant": merchant,
        "merchant_category": category,
        "channel": random.choice(CHANNELS),
        "location": random.choice(LOCATIONS),
    }


HEADERS = {"Content-Type": "application/json"}


def obter_token(base_url: str) -> str:
    """Pede um JWT de teste ao gateway (POST /api/v1/auth/token)."""
    req = urllib.request.Request(
        f"{base_url}/api/v1/auth/token", data=json.dumps({"client_id": "loadgen"}).encode(), headers=HEADERS
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        return json.loads(resp.read())["access_token"]


def post(url: str, payload: dict):
    body = json.dumps(payload).encode()
    req = urllib.request.Request(url, data=body, headers=HEADERS)
    start = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            resp.read()
            status = resp.status
    except urllib.error.HTTPError as exc:
        status = exc.code
    except OSError:
        status = 0
    return status, time.perf_counter() - start


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--url", default="http://localhost:8080", help="base do gateway")
    p.add_argument("--modo", choices=["lotes", "predict"], default="lotes")
    p.add_argument("--lotes", type=int, default=20, help="[lotes] quantidade de lotes")
    p.add_argument("--tamanho", type=int, default=10, help="[lotes] transações por lote")
    p.add_argument("--total", type=int, default=200, help="[predict] total de requisições")
    p.add_argument("--concurrency", type=int, default=8)
    p.add_argument("--contas", type=int, default=200, help="contas distintas (menos = mais cache)")
    p.add_argument("--prefixo", default=f"carga-{int(time.time())}", help="prefixo do lote_id")
    a = p.parse_args()
    HEADERS["Authorization"] = f"Bearer {obter_token(a.url)}"

    if a.modo == "lotes":
        endpoint = f"{a.url}/api/v1/lotes"
        jobs = [
            {"lote_id": f"{a.prefixo}-{i}", "transacoes": [make_tx(a.contas) for _ in range(a.tamanho)]}
            for i in range(a.lotes)
        ]
        esperado = a.lotes * a.tamanho
    else:
        endpoint = f"{a.url}/api/v1/predict"
        jobs = [make_tx(a.contas) for _ in range(a.total)]
        esperado = a.total

    lat, codes, lock = [], {}, threading.Lock()

    def run(job):
        status, elapsed = post(endpoint, job)
        with lock:
            codes[status] = codes.get(status, 0) + 1
            if 200 <= status < 300:
                lat.append(elapsed)

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=a.concurrency) as ex:
        list(ex.map(run, jobs))
    dur = time.perf_counter() - t0

    print(f"modo={a.modo} requisições={len(jobs)} status={dict(sorted(codes.items()))} "
          f"tempo={dur:.2f}s throughput={len(lat) / dur:.1f}/s")
    if len(lat) >= 2:
        cuts = statistics.quantiles(lat, n=100)
        print(f"p50={cuts[49] * 1000:.1f}ms p95={cuts[94] * 1000:.1f}ms p99={cuts[98] * 1000:.1f}ms")
    if a.modo == "lotes":
        print(f"transações enviadas={esperado}  prefixo={a.prefixo}")
        print(f"conferir: select count(*) from predicoes where lote_id like '{a.prefixo}-%';")


if __name__ == "__main__":
    main()
