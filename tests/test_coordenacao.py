"""Teste de integração da eleição de líder (precisa de um PostgreSQL de verdade).

Roda no CI com o serviço postgres do GitHub Actions. Localmente:
    TEST_DATABASE_URL=postgresql://user:senha@localhost:5432/db pytest tests/test_coordenacao.py
"""

import asyncio
import os

import pytest

from conftest import carregar

DSN = os.getenv("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not DSN, reason="TEST_DATABASE_URL não definido")

os.environ["AGREGACAO_INTERVALO_SECONDS"] = "0.2"
coordenacao = carregar("worker", "coordenacao")
asyncpg = pytest.importorskip("asyncpg")


async def _preparar():
    conn = await asyncpg.connect(DSN)
    await conn.execute("""
        DROP TABLE IF EXISTS resumo_contas, execucoes_agregacao, predicoes;
        CREATE TABLE predicoes (
            lote_id TEXT, transaction_id TEXT, account_id TEXT, amount NUMERIC(14,2),
            decision TEXT, risk_score DOUBLE PRECISION, model_version TEXT, cached BOOLEAN,
            processado_em TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (lote_id, transaction_id));
        INSERT INTO predicoes VALUES
            ('L1','t1','acc-1',100,'aprovar',0.1,'m',false, now()),
            ('L1','t2','acc-1',9000,'bloquear',0.9,'m',false, now()),
            ('L1','t3','acc-2',50,'revisar',0.5,'m',false, now());
    """)
    await conn.close()


async def _cenario():
    await _preparar()
    paradas = [asyncio.Event() for _ in range(3)]
    tarefas = []
    for i, stop in enumerate(paradas):
        # Cada "réplica" usa um nome de instância diferente.
        tarefas.append(asyncio.create_task(coordenacao.coordenacao_loop(DSN, stop, f"replica-{i}")))
        await asyncio.sleep(0.05)
    await asyncio.sleep(1.0)

    conn = await asyncpg.connect(DSN)
    instancias = await conn.fetch("SELECT DISTINCT instancia FROM execucoes_agregacao")
    resumo = {r["account_id"]: r for r in await conn.fetch("SELECT * FROM resumo_contas")}

    # Derruba o líder: outra réplica precisa assumir.
    lider = instancias[0]["instancia"]
    idx = int(lider.split("-")[1])
    paradas[idx].set()
    await tarefas[idx]
    await asyncio.sleep(1.0)
    depois = await conn.fetch(
        "SELECT DISTINCT instancia FROM execucoes_agregacao WHERE instancia <> $1", lider
    )
    for s in paradas:
        s.set()
    await asyncio.gather(*tarefas)
    await conn.close()
    return instancias, resumo, depois


def test_so_uma_replica_executa_e_outra_assume_quando_o_lider_cai():
    instancias, resumo, depois = asyncio.run(_cenario())
    assert len(instancias) == 1, f"mais de uma réplica executou: {instancias}"
    assert resumo["acc-1"]["transacoes"] == 2 and resumo["acc-1"]["bloqueadas"] == 1
    assert resumo["acc-2"]["revisadas"] == 1
    assert len(depois) == 1, "nenhuma (ou mais de uma) réplica assumiu após a queda do líder"
