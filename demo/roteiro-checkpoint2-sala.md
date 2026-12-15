# Roteiro da demo em sala: Checkpoint 2 (Docker Compose)

O professor cobra estes 5 itens no Checkpoint 2:

1. A tag `checkpoint-2` existe no repositório.
2. `git clone` + `docker compose up` sobem todos os serviços numa máquina limpa.
3. Uma predição síncrona passa pelo gateway e um lote passa pelo broker.
4. Há um Dockerfile por serviço, o `.env` fica fora do Git e o `.env.example` é versionado.
5. O README traz o passo a passo de execução.

Duração: cerca de 5 a 7 minutos. Cada integrante conduz pelo menos um bloco.

---

## Antes da aula (no dia anterior)

- Use a máquina que tem Docker. O notebook da Layla funciona, mas precisa do Docker Desktop aberto.
- No Windows, rode tudo no **Git Bash**, porque os comandos `curl` abaixo não funcionam no PowerShell.
- Faça um ensaio completo e deixe as imagens já construídas, para não depender da internet da sala:
  ```sh
  git clone https://github.com/lay127/fraud-guard && cd fraud-guard
  cp .env.example .env
  docker compose up -d --build --wait
  docker compose down          # mantém as imagens construídas
  ```
- Se o cluster kind ainda estiver rodando, apague-o antes para liberar memória: `kind delete cluster --name fraud-guard`.
- Deixe abertos o terminal (fonte grande), o GitHub do repositório e o diagrama (`docs/proposta/`).

---

## Bloco 1: repositório e arquitetura (Layla, cerca de 1 min)

1. No GitHub, mostre a **tag `checkpoint-2`** (Tags → checkpoint-2).
2. Mostre o diagrama: o caminho síncrono (cliente → gateway → inferência → Redis) e o assíncrono (gateway → API → Kafka → worker → PostgreSQL).
3. No repositório, mostre:
   - `services/*/Dockerfile`: um por serviço (gateway, inference, api, worker);
   - `.env.example` versionado e `.gitignore` contendo `.env`;
   - a seção "Como subir (Docker Compose)" do README.

**Fala curta:** "São 4 serviços e um banco por serviço. Os segredos ficam no `.env`, que não vai para o Git."

## Bloco 2: subir tudo do zero (Alice, cerca de 2 min)

```sh
git clone https://github.com/lay127/fraud-guard && cd fraud-guard
cp .env.example .env
docker compose up -d --build --wait
docker compose ps
```

**Resultado esperado:** todos os serviços aparecem como `healthy` e o `kafka-init` como `Exited (0)`, porque ele só cria os tópicos e termina.

**Fala curta:** "O `--wait` só termina quando todos os healthchecks passam. O `depends_on` garante a ordem de subida."

## Bloco 3: predição síncrona pelo gateway (Glória, cerca de 1,5 min)

```sh
TX='{"transaction_id":"tx-1","account_id":"acc-42","amount":250.0,"timestamp":"2026-12-04T10:00:00Z","merchant":"Supermercado Central","merchant_category":"mercado","channel":"pos","location":"Belo Horizonte-BR"}'

# sem token: o gateway recusa (401)
curl -s -o /dev/null -w '%{http_code}\n' localhost:8080/api/v1/predict -H 'Content-Type: application/json' -d "$TX"

# com token
TOKEN=$(curl -s -X POST localhost:8080/api/v1/auth/token | python -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')
AUTH="Authorization: Bearer $TOKEN"
curl -s localhost:8080/api/v1/predict -H 'Content-Type: application/json' -H "$AUTH" -d "$TX"
curl -s localhost:8080/api/v1/predict -H 'Content-Type: application/json' -H "$AUTH" -d "$TX"
```

**Resultado esperado:** primeiro `401`. Depois, a resposta traz `risk_score` e `decision`. Na segunda chamada aparece `"cached": true`, porque o resultado veio do Redis.

## Bloco 4: lote pelo broker (Layla, cerca de 2 min)

```sh
curl -s localhost:8080/api/v1/lotes -H 'Content-Type: application/json' -H "$AUTH" \
     -d '{"lote_id":"demo-1","transacoes":['"$TX"']}'
# o mesmo lote de novo: não duplica
curl -s localhost:8080/api/v1/lotes -H 'Content-Type: application/json' -H "$AUTH" \
     -d '{"lote_id":"demo-1","transacoes":['"$TX"']}'

docker compose logs worker --tail 20
docker compose exec predicoes-db psql -U predicoes -d predicoes \
     -c 'select lote_id, transaction_id, decision, risk_score from predicoes'
```

**Resultado esperado:** a primeira chamada responde `202` (publicado no Kafka). A segunda responde `200 ja_recebido`, ou seja, é idempotente. O log do worker mostra o lote processado, e a consulta retorna **uma** linha com `demo-1`.

**Fala curta:** "O lote vai do gateway para a API, que grava no banco dela e publica no Kafka. O worker consome, pede o score para a inferência e grava no banco dele."

## Encerramento (qualquer integrante, 15 s)

```sh
docker compose down
```

---

## Se algo der errado

| Problema | O que fazer |
|---|---|
| `docker compose up` demora ou falha no build | Use as imagens do ensaio: `docker compose up -d --wait`, sem `--build`. |
| Serviço `unhealthy` | `docker compose logs <serviço> --tail 30`. Se for o Kafka, espere 20 s e rode `docker compose up -d --wait` de novo. |
| Porta 8080 ou 8000 ocupada | Feche o outro programa, ou rode `kind delete cluster --name fraud-guard`. |
| `python` não encontrado no Git Bash | Troque `python` por `python3` ou `py`. |
| A consulta no banco vem vazia | Espere uns 5 s, porque o worker é assíncrono, e repita o `select`. |

## Checklist final (marcar na hora)

- [ ] Tag `checkpoint-2` mostrada
- [ ] `docker compose ps` com todos `healthy`
- [ ] Predição pelo gateway (401 sem token e 200 com token, com cache na 2ª chamada)
- [ ] Lote `202` e registro no `db_predicoes`
- [ ] Dockerfiles, `.env.example` e `.gitignore` mostrados
- [ ] README mostrado
