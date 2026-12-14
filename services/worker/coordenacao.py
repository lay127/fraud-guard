"""Coordenação distribuída (U02): eleição de líder com pg_advisory_lock.

Problema: a agregação periódica do risco por conta (tabela `resumo_contas`) é uma
tarefa *singleton*. Se cada réplica do worker a executasse, o trabalho seria repetido
N vezes e as execuções concorrentes disputariam as mesmas linhas.

Mecanismo: cada réplica abre uma conexão dedicada ao db_predicoes e tenta
`pg_try_advisory_lock(LOCK_ID)`. O lock é de sessão: só uma conexão o detém por vez.
- Quem consegue vira **líder** e executa a agregação a cada AGREGACAO_INTERVALO_SECONDS.
- As demais ficam como **seguidoras** e tentam de novo a cada ciclo.
- O lock funciona como um *lease* preso à conexão: se o pod do líder cair, a conexão
  fecha, o PostgreSQL libera o lock e outra réplica assume no ciclo seguinte.

Prova: cada execução grava uma linha em `execucoes_agregacao` (instância, início, fim).
Com 3 réplicas, a consulta abaixo mostra execuções de uma única instância por vez:
    SELECT instancia, count(*), min(inicio), max(fim)
    FROM execucoes_agregacao GROUP BY instancia ORDER BY min(inicio);
"""

import asyncio
import logging
import os
import socket
import time

import asyncpg
from prometheus_client import Counter, Gauge, Histogram

log = logging.getLogger("worker.coordenacao")

INSTANCIA = os.getenv("HOSTNAME") or socket.gethostname()
# Identificador do lock (bigint arbitrário, fixo para todo o sistema).
LOCK_ID = int(os.getenv("AGREGACAO_LOCK_ID", "727001"))
INTERVALO = float(os.getenv("AGREGACAO_INTERVALO_SECONDS", "30"))
JANELA_HORAS = int(os.getenv("AGREGACAO_JANELA_HORAS", "24"))

LIDER = Gauge("worker_coordenacao_lider", "1 se esta réplica detém o lock de agregação.")
EXECUCOES = Counter("worker_agregacoes_total", "Execuções da agregação periódica.", ["resultado"])
DURACAO = Histogram("worker_agregacao_duracao_seconds", "Duração de uma execução da agregação.")

DDL = """
CREATE TABLE IF NOT EXISTS resumo_contas (
    account_id      TEXT PRIMARY KEY,
    transacoes      INTEGER NOT NULL,
    aprovadas       INTEGER NOT NULL,
    revisadas       INTEGER NOT NULL,
    bloqueadas      INTEGER NOT NULL,
    risco_medio     DOUBLE PRECISION NOT NULL,
    risco_maximo    DOUBLE PRECISION NOT NULL,
    valor_total     NUMERIC(16, 2) NOT NULL,
    atualizado_por  TEXT NOT NULL,
    atualizado_em   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS execucoes_agregacao (
    id         BIGSERIAL PRIMARY KEY,
    instancia  TEXT NOT NULL,
    inicio     TIMESTAMPTZ NOT NULL,
    fim        TIMESTAMPTZ NOT NULL DEFAULT now(),
    contas     INTEGER NOT NULL
);
"""

# Recalcula o resumo da janela inteira (idempotente: rodar duas vezes dá o mesmo resultado).
AGREGAR = """
WITH janela AS (
    SELECT account_id,
           count(*)                                    AS transacoes,
           count(*) FILTER (WHERE decision = 'aprovar')  AS aprovadas,
           count(*) FILTER (WHERE decision = 'revisar')  AS revisadas,
           count(*) FILTER (WHERE decision = 'bloquear') AS bloqueadas,
           avg(risk_score)                             AS risco_medio,
           max(risk_score)                             AS risco_maximo,
           coalesce(sum(amount), 0)                    AS valor_total
    FROM predicoes
    WHERE account_id IS NOT NULL
      AND processado_em >= now() - make_interval(hours => $1)
    GROUP BY account_id
), apagadas AS (
    DELETE FROM resumo_contas r
    WHERE NOT EXISTS (SELECT 1 FROM janela j WHERE j.account_id = r.account_id)
)
INSERT INTO resumo_contas (account_id, transacoes, aprovadas, revisadas, bloqueadas,
                           risco_medio, risco_maximo, valor_total, atualizado_por, atualizado_em)
SELECT account_id, transacoes, aprovadas, revisadas, bloqueadas,
       risco_medio, risco_maximo, valor_total, $2, now()
FROM janela
ON CONFLICT (account_id) DO UPDATE SET
    transacoes = EXCLUDED.transacoes,
    aprovadas = EXCLUDED.aprovadas,
    revisadas = EXCLUDED.revisadas,
    bloqueadas = EXCLUDED.bloqueadas,
    risco_medio = EXCLUDED.risco_medio,
    risco_maximo = EXCLUDED.risco_maximo,
    valor_total = EXCLUDED.valor_total,
    atualizado_por = EXCLUDED.atualizado_por,
    atualizado_em = EXCLUDED.atualizado_em
"""


async def _agregar(conn: asyncpg.Connection, instancia: str) -> int:
    inicio = time.time()
    with DURACAO.time():
        async with conn.transaction():
            inicio_db = await conn.fetchval("SELECT now()")
            status = await conn.execute(AGREGAR, JANELA_HORAS, instancia)
            contas = int(status.split()[-1])
            await conn.execute(
                "INSERT INTO execucoes_agregacao (instancia, inicio, contas) VALUES ($1, $2, $3)",
                instancia, inicio_db, contas,
            )
    EXECUCOES.labels(resultado="ok").inc()
    log.info("agregacao_executada", extra={"instancia": instancia, "contas": contas,
                                           "duracao_ms": round((time.time() - inicio) * 1000, 1)})
    return contas


async def coordenacao_loop(dsn: str, stop: asyncio.Event, instancia: str = INSTANCIA) -> None:
    """Laço de eleição de líder + execução da tarefa singleton."""
    conn: asyncpg.Connection | None = None
    lider = False
    avisou_seguidor = False
    LIDER.set(0)
    log.info("coordenacao_iniciada", extra={"instancia": instancia, "lock_id": LOCK_ID,
                                             "intervalo_s": INTERVALO})
    try:
        while not stop.is_set():
            try:
                if conn is None or conn.is_closed():
                    lider = False
                    LIDER.set(0)
                    conn = await asyncpg.connect(dsn, timeout=5)

                if not lider:
                    lider = await conn.fetchval("SELECT pg_try_advisory_lock($1)", LOCK_ID)
                    if lider:
                        # Só o líder cria as tabelas: evita corrida de CREATE TABLE entre réplicas.
                        await conn.execute(DDL)
                        LIDER.set(1)
                        avisou_seguidor = False
                        log.info("coordenacao_lider_eleito",
                                 extra={"instancia": instancia, "lock_id": LOCK_ID})
                    elif not avisou_seguidor:
                        # Loga só na transição para não poluir; o gauge mostra o estado atual.
                        avisou_seguidor = True
                        log.info("coordenacao_seguidor_aguardando",
                                 extra={"instancia": instancia, "lock_id": LOCK_ID})

                if lider:
                    await _agregar(conn, instancia)
            except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, asyncio.TimeoutError) as exc:
                # Perdeu a conexão: o lock (de sessão) também se perde. Volta a disputar.
                EXECUCOES.labels(resultado="erro").inc()
                if lider:
                    log.warning("coordenacao_lideranca_perdida",
                                extra={"instancia": instancia, "erro": repr(exc)})
                else:
                    log.warning("coordenacao_erro", extra={"instancia": instancia, "erro": repr(exc)})
                lider = False
                LIDER.set(0)
                if conn is not None:
                    conn.terminate()
                conn = None

            try:
                await asyncio.wait_for(stop.wait(), timeout=INTERVALO)
            except asyncio.TimeoutError:
                pass
    finally:
        LIDER.set(0)
        if conn is not None and not conn.is_closed():
            if lider:
                try:
                    await conn.fetchval("SELECT pg_advisory_unlock($1)", LOCK_ID)
                    log.info("coordenacao_lock_liberado", extra={"instancia": instancia})
                except (asyncpg.PostgresError, OSError):
                    pass
            await conn.close()
