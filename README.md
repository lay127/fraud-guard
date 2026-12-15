# FraudGuard

Plataforma distribuída de inferência para **detecção de fraude em transações
com cartão**. Projeto Integrador da disciplina Sistemas Distribuídos e
Computação em Nuvem (Ciência de Dados e Inteligência Artificial, PUC Minas).

Para cada transação recebida, o sistema prediz se ela é **legítima** ou
**suspeita de fraude** e devolve um *score* de risco e a versão do modelo. As
transações podem ser avaliadas de forma **síncrona** (autorização em tempo
real) ou enviadas em **lotes assíncronos** para reanálise em segundo plano. O
serviço de inferência escala conforme a carga, o histórico de predições fica
persistido e resultados repetidos são servidos do cache.

> Status: **entrega final concluída** (tag `entrega-final`). Os serviços rodam
> no Docker Compose (Checkpoint 2) e no Kubernetes (kind), com Kafka,
> PostgreSQL, Redis, Ingress, ConfigMap/Secret, HPA na inferência e
> observabilidade com Prometheus, Grafana e Jaeger.

## Entrega final

- **Relatório técnico:** _link do PDF (preencher)_
- **Vídeo da demonstração (até 10 min):** _link do vídeo (preencher)_
- **Roteiro da demonstração:** [`demo/roteiro.md`](demo/roteiro.md)
  (Kubernetes, reprodutível); demo em sala do Checkpoint 2:
  [`demo/roteiro-checkpoint2-sala.md`](demo/roteiro-checkpoint2-sala.md)
- **Resultados no Kubernetes (kind, 1 nó):** testes de fumaça 18/18 OK;
  20.000 predições pelo Ingress com 99,9% de sucesso a ~7,3 req/s
  (p50/p95 ≈ 2,1/2,4 s com 16 requisições simultâneas); HPA da inferência
  de 2 a 5 réplicas; pod da inferência recriado em ~13 s; *failover* do
  líder do worker entre 1,1 s e 10,4 s.

## Stack

Escolhida pelo grupo (detalhes e justificativas na proposta e no relatório):

- Serviços em Python (FastAPI), com Docker e Docker Compose para desenvolvimento
- Kubernetes (kind ou minikube) com HPA no serviço de inferência
- Mensageria: Apache Kafka
- Dados: PostgreSQL (banco por serviço) e Redis (cache)
- Observabilidade: Prometheus, Grafana e OpenTelemetry
- CI: GitHub Actions

## Estrutura do repositório

```
fraud-guard/
├── services/
│   ├── inference/      # serviço de inferência (base do starter kit)
│   ├── gateway/        # API Gateway: autenticação, roteamento, rate limiting
│   ├── api/            # API de pedidos: recebe lotes e registra o histórico
│   └── worker/         # consumidor do broker que processa os lotes
├── k8s/                # manifestos Kubernetes
├── observability/      # configuração de Prometheus, Grafana e OpenTelemetry
├── tools/              # utilitários (gerador de carga, exportação do OpenAPI)
├── tests/              # testes automatizados (pytest)
├── demo/               # roteiros da demonstração (entrega final e Checkpoint 2)
├── docs/
│   ├── openapi/        # contrato síncrono (OpenAPI 3) do gateway, inferência e api
│   ├── proposta/       # proposta do Checkpoint 1 e diagrama
│   └── starter-kit.md  # README original do starter kit
├── .github/workflows/  # CI: testes, contrato OpenAPI e imagens no GHCR
├── docker-compose.yml
└── .env.example
```

## Como subir (Docker Compose)

Pré-requisitos: Docker com Compose v2 (`docker compose version`) e Python 3.12
(só para o gerador de carga).

```sh
cp .env.example .env               # segredos locais (o .env não é versionado)
docker compose up -d --build --wait
docker compose ps                  # tudo "healthy"; kafka-init "Exited (0)"
```

O `--wait` só termina quando todos os *healthchecks* passam. A ordem de
subida é controlada por `depends_on`: o Kafka fica saudável, o `kafka-init`
cria os tópicos e só então sobem os serviços que dependem deles.

| Serviço | Porta no host | Na rede do Compose | Papel |
|---|---|---|---|
| `inference` | 8000 | `inference:8000` | Inferência (score de fraude); docs em `/docs` |
| `cache` (Redis 7.4) | --- | `cache:6379` | Cache de predições e lock distribuído (com senha) |
| `kafka` (Kafka 4.3, KRaft) | --- | `kafka:9092` | Broker do fluxo assíncrono |
| `kafka-init` | --- | --- | Cria os tópicos `transacoes.lote` (3 partições) e `transacoes.lote.dlq` e termina |
| `transacoes-db` (PostgreSQL 17) | --- | `transacoes-db:5432` | `db_transacoes`, dono: Serviço de Transações |
| `predicoes-db` (PostgreSQL 17) | --- | `predicoes-db:5432` | `db_predicoes`, dono: Worker de Fraude |
| `gateway` | 8080 | `gateway:8000` | API Gateway: `/api/v1/predict` (síncrono) e `/api/v1/lotes` (assíncrono) |
| `api` | --- | `api:8000` | Serviço de Transações: grava o lote no `db_transacoes` e publica no Kafka |
| `worker` | --- | --- | Worker de Fraude: consome o tópico, chama a inferência e grava no `db_predicoes` |

### Testes rápidos

```sh
# Uma transação de exemplo
TX='{"transaction_id":"tx-1","account_id":"acc-42","amount":250.0,"timestamp":"2026-12-04T10:00:00Z","merchant":"Supermercado Central","merchant_category":"mercado","channel":"pos","location":"Belo Horizonte-BR"}'

# JWT: sem token o gateway responde 401; o token de teste vem de /api/v1/auth/token
curl -s -o /dev/null -w '%{http_code}\n' localhost:8080/api/v1/predict -H 'Content-Type: application/json' -d "$TX"   # 401
TOKEN=$(curl -s -X POST localhost:8080/api/v1/auth/token | python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')
AUTH="Authorization: Bearer $TOKEN"

# Fluxo síncrono pelo gateway (a 2ª chamada volta com "cached": true)
curl -s localhost:8080/api/v1/predict -H 'Content-Type: application/json' -H "$AUTH" -d "$TX"
curl -s localhost:8080/api/v1/predict -H 'Content-Type: application/json' -H "$AUTH" -d "$TX"

# Fluxo assíncrono: gateway -> API -> Kafka -> worker -> db_predicoes
curl -s localhost:8080/api/v1/lotes -H 'Content-Type: application/json' -H "$AUTH" \
     -d '{"lote_id":"demo-1","transacoes":['"$TX"']}'          # 202 publicado
curl -s localhost:8080/api/v1/lotes -H 'Content-Type: application/json' -H "$AUTH" \
     -d '{"lote_id":"demo-1","transacoes":['"$TX"']}'          # 200 ja_recebido (idempotente)
docker compose exec predicoes-db psql -U predicoes -d predicoes \
     -c 'select lote_id, transaction_id, decision, risk_score, cached from predicoes'

# Geradores de carga (pelo gateway, pedem o token sozinhos; ver --help)
python3.12 tools/loadgen_lotes.py --lotes 50 --tamanho 20 --prefixo carga
python3.12 tools/loadgen_lotes.py --modo predict --total 500 --concurrency 16
python3.12 tools/loadgen.py --duration 20     # direto na inferência (HPA)

# Redis (a senha vem do .env)
docker compose exec cache redis-cli ping

# Kafka: listar tópicos; uma mensagem inválida publicada direto no tópico
# é recusada pelo worker e vai para a DLQ
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
echo '{"lote_id":"teste"}' | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic transacoes.lote
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic transacoes.lote.dlq --from-beginning --max-messages 1

# PostgreSQL
docker compose exec transacoes-db psql -U transacoes -d transacoes -c 'select 1'
docker compose exec predicoes-db psql -U predicoes -d predicoes -c 'select 1'
```

Para parar: `docker compose down` (ou `docker compose down -v` para apagar os
dados). Para o Kubernetes, veja a seção
[Como implantar (Kubernetes)](#como-implantar-kubernetes).

### Coordenação: agregação periódica com eleição de líder (U02)

O worker roda uma tarefa *singleton*: a cada `AGREGACAO_INTERVALO_SECONDS`
recalcula o resumo de risco por conta (tabela `resumo_contas` no
`db_predicoes`, janela de `AGREGACAO_JANELA_HORAS`). Para que só **uma**
réplica a execute, cada worker disputa um `pg_try_advisory_lock` numa conexão
dedicada (`services/worker/coordenacao.py`). O lock é de sessão e funciona
como *lease*: se o líder cair, a conexão fecha, o PostgreSQL libera o lock e
outra réplica assume no ciclo seguinte.

```sh
docker compose up -d --scale worker=3 --wait
docker compose logs worker | grep -E 'coordenacao_|agregacao_'   # 1 líder, 2 seguidores
# Prova: cada execução registra a instância; só uma aparece por período
docker compose exec predicoes-db psql -U predicoes -d predicoes -c \
  "select instancia, count(*), min(inicio), max(fim) from execucoes_agregacao group by 1 order by 3"
# Failover: derrube o líder e repita a consulta após ~30 s
docker kill <container-do-lider>
```

### Métricas e logs estruturados (U07)

- Todos os serviços expõem `/metrics` no formato Prometheus. O worker, que não
  tem API HTTP, publica em `worker:9100/metrics`: `worker_lotes_total`,
  `worker_transacoes_total`, `worker_dlq_total`,
  `worker_inferencia_retries_total`, `worker_lote_duracao_seconds`,
  `worker_coordenacao_lider` e `worker_agregacoes_total`.
- Os logs saem em JSON, uma linha por evento (`ts`, `level`, `service`,
  `instance`, `msg` e campos extras). Com o OpenTelemetry ativo, cada linha
  inclui `trace_id` e `span_id` do span corrente (`services/*/jsonlog.py`).
  `LOG_FORMAT=text` volta ao formato legível em desenvolvimento.

### Contrato síncrono (OpenAPI) e testes

```sh
python tools/export_openapi.py          # gera docs/openapi/{gateway,inference,api}.json
python tools/export_openapi.py --check  # o CI falha se o contrato versionado estiver desatualizado
pip install -r requirements-dev.txt
python -m pytest tests                   # o teste de coordenação usa TEST_DATABASE_URL (PostgreSQL)
```

Ao mudar uma rota ou um modelo de dados de um serviço HTTP, rode
`python tools/export_openapi.py` e versione os JSON junto com a mudança.

### CI/CD (GitHub Actions)

`.github/workflows/ci.yml` roda em todo push e pull request: testes com um
PostgreSQL de serviço, verificação do OpenAPI e build das quatro imagens. Em
push na `main` e em tags, publica as imagens em
`ghcr.io/lay127/fraud-guard-<serviço>` com a tag do commit (e a tag git, como
`entrega-final`).

### Segredos e versões

- Senhas, `JWT_SECRET` e o ID do cluster Kafka ficam no `.env`, que está no
  `.gitignore`. O `.env.example` (versionado) traz valores só de
  desenvolvimento local; cada pessoa copia e ajusta.
- As versões das imagens são fixadas no `.env` (`REDIS_VERSION`,
  `KAFKA_VERSION`, `POSTGRES_VERSION`) e as imagens do grupo usam tag
  `0.1.0`. Nunca use `:latest`.
- Variáveis já disponíveis para os serviços do grupo: `DATABASE_URL`,
  `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC_LOTES`, `KAFKA_TOPIC_DLQ`,
  `KAFKA_CONSUMER_GROUP`, `INFERENCE_URL`, `REDIS_URL` e `JWT_SECRET` (veja
  cada serviço no `docker-compose.yml`).

### Por que Kafka no lugar do RabbitMQ do starter kit

O fluxo assíncrono processa lotes de transações que precisam ser
reprocessáveis e auditáveis. O Kafka guarda as mensagens num log
persistente (dá para reler um lote), particiona o tópico para vários
workers consumirem em paralelo no mesmo *consumer group* e roda em modo
KRaft, sem ZooKeeper, o que mantém o Compose leve.

### Checkpoint 2

A tag `checkpoint-2` marca o commit demonstrado em sala:

```sh
git tag -a checkpoint-2 -m "Checkpoint 2: serviços no Docker Compose"
git push origin checkpoint-2
```

## Como implantar (Kubernetes)

Tudo roda num cluster **kind** de um nó, no namespace `fraud-guard`: os 4
serviços, Kafka, os 2 PostgreSQL e o Redis. A entrada é por **Ingress**
(Traefik) em `http://localhost/`. A inferência escala com **HPA**, que lê a
CPU pelo **metrics-server**.

### Manifestos

```
k8s/
├── kustomization.yaml        # ponto de entrada: kubectl apply -k k8s/
├── kind-config.yaml          # cluster kind (NodePort 30080 -> porta 80 do host)
├── secret.env.example        # modelo do Secret (copie para secret.env, fora do Git)
├── base/
│   ├── namespace.yaml
│   └── configmap.yaml        # configuração não sensível (fraud-guard-config)
├── data/
│   ├── redis.yaml            # Deployment + Service "cache"
│   ├── kafka.yaml            # StatefulSet KRaft + PVC + Services kafka / kafka-headless
│   ├── kafka-init-job.yaml   # Job que cria transacoes.lote (3 partições) e a DLQ
│   ├── transacoes-db.yaml    # StatefulSet PostgreSQL + PVC (dono: api)
│   └── predicoes-db.yaml     # StatefulSet PostgreSQL + PVC (dono: worker)
├── apps/
│   ├── inference.yaml        # Deployment + Service
│   ├── inference-hpa.yaml    # HPA: 2 a 5 réplicas, alvo de 60% de CPU
│   ├── gateway.yaml          # Deployment + Service
│   ├── api.yaml              # Deployment + Service (+ initContainer wait-for-topic)
│   ├── worker.yaml           # Deployment (+ initContainer wait-for-topic)
│   └── wait_for_topic.py     # script do initContainer (vira ConfigMap)
├── ingress/
│   └── ingress.yaml          # /api, /healthz, /readyz -> gateway
└── addons/
    ├── metrics-server/       # manifesto oficial v0.8.1 + --kubelet-insecure-tls
    └── traefik-values.yaml   # valores do chart Helm do Traefik
```

| Recurso | Tipo | Probes | requests / limits |
|---|---|---|---|
| `inference` | Deployment (2 a 5 via HPA) | liveness `/healthz`, readiness `/readyz` (Redis) | 100m/64Mi · 500m/192Mi |
| `gateway` | Deployment | liveness `/healthz`, readiness `/readyz` (inferência) | 50m/64Mi · 500m/192Mi |
| `api` | Deployment | liveness `/healthz`, readiness `/readyz` (PostgreSQL) | 50m/64Mi · 500m/192Mi |
| `worker` | Deployment | liveness: heartbeat com menos de 30 s | 50m/64Mi · 500m/192Mi |
| `cache` (Redis) | Deployment | `redis-cli ping` | 25m/32Mi · 250m/96Mi |
| `kafka` | StatefulSet + PVC 1Gi | startup/readiness/liveness TCP 9092 | 200m/400Mi · 1/640Mi |
| `transacoes-db`, `predicoes-db` | StatefulSet + PVC 1Gi | `pg_isready` | 50m/64Mi · 500m/256Mi |
| `kafka-init` | Job | --- | 50m/128Mi · 500m/320Mi |

Os valores são enxutos de propósito: o cluster foi testado num notebook com
4 GB de RAM.

**Decisões:**

- **ConfigMap e Secret.** A configuração vai no ConfigMap `fraud-guard-config`
  e as credenciais no Secret `fraud-guard-secrets`, que o Kustomize gera a
  partir de `k8s/secret.env` (no `.gitignore`). Nenhuma senha aparece nos
  manifestos versionados. A `DATABASE_URL` e o `REDIS_URL` são montados no
  próprio pod a partir do Secret (`$(DB_USER):$(DB_PASSWORD)@...`). O sufixo
  de hash no nome do Secret reinicia os pods quando um valor muda.
- **Ordem de subida.** O `depends_on` do Compose vira um Job (`kafka-init`)
  mais um initContainer na `api` e no `worker`, que esperam o tópico existir.
  Assim o consumidor não sobe antes do tópico, já que o auto-create está
  desligado.
- **Kafka.** Usa `enableServiceLinks: false`. Sem isso, o Service `kafka` faz
  o Kubernetes injetar `KAFKA_PORT=tcp://...`, que a imagem `apache/kafka` lê
  como configuração, e o broker não sobe. As probes são TCP, porque o
  `kafka-broker-api-versions.sh` abre uma JVM a cada execução.
- **Worker.** A liveness confere a *idade* do heartbeat. Um worker travado é
  reiniciado. No Compose só se conferia se o arquivo existia.
- **Ingress com Traefik.** O ingress-nginx foi aposentado em março de 2026. O
  Traefik é mantido e implementa Ingress e Gateway API. Só o gateway fica
  exposto; os demais serviços são `ClusterIP`.
- **HPA.** Usa `autoscaling/v2` com 60% de CPU sobre `requests.cpu=100m`. Sobe
  até 2 pods a cada 30 s e desce 1 pod a cada 30 s, depois de 2 min de
  estabilização.

### Pré-requisitos

Docker, `kubectl`, [kind](https://kind.sigs.k8s.io/) e
[helm](https://helm.sh/). No Windows:
`winget install Kubernetes.kind Helm.Helm` (o `kubectl` vem com o Docker
Desktop). Python 3 para os testes de carga.

### Passo a passo

Com `make` (Linux, macOS, WSL ou Git Bash com make):

```sh
make k8s-up          # cluster + build + imagens + addons + apply + espera
make k8s-test        # testes de fumaça
make k8s-hpa-test    # carga + kubectl get hpa -w
make k8s-down        # apaga o cluster
```

Sem `make`, os mesmos passos com `kubectl apply -k`:

```sh
# 1. Cluster kind (porta 80 do host -> Ingress)
kind create cluster --config k8s/kind-config.yaml

# 2. Imagens do grupo (tag fixa 0.1.0, nunca :latest) carregadas no nó
docker compose build inference gateway api worker
kind load docker-image fraud-guard/inference:0.1.0 fraud-guard/gateway:0.1.0 \
     fraud-guard/api:0.1.0 fraud-guard/worker:0.1.0 --name fraud-guard
#    Com pouca RAM no host, use a importação por streaming no lugar do kind load:
#    docker save fraud-guard/inference:0.1.0 fraud-guard/gateway:0.1.0 fraud-guard/api:0.1.0 fraud-guard/worker:0.1.0 \
#      | docker exec -i fraud-guard-control-plane ctr -n k8s.io images import --all-platforms -

# 3. Addons: metrics-server (para o HPA) e Traefik (controlador de Ingress)
kubectl apply -k k8s/addons/metrics-server
helm repo add traefik https://traefik.github.io/charts
helm upgrade --install traefik traefik/traefik --version 43.2.0 \
     -n traefik --create-namespace -f k8s/addons/traefik-values.yaml --wait

# 4. Segredos (o arquivo real não é versionado)
cp k8s/secret.env.example k8s/secret.env      # e troque os valores

# 5. Aplicação
kubectl apply -k k8s/
kubectl -n fraud-guard wait --for=condition=complete job/kafka-init --timeout=300s
kubectl -n fraud-guard get pods,svc,ingress,hpa,pvc
```

### Testes

```sh
sh tools/k8s_smoke.sh     # pods prontos, Ingress, fluxo síncrono + cache,
                          # lote assíncrono + idempotência, DLQ, ConfigMap/Secret, HPA
```

Os mesmos testes do Compose também funcionam trocando `localhost:8080` por
`localhost`:

```sh
TX='{"transaction_id":"tx-1","account_id":"acc-42","amount":250.0,"timestamp":"2026-12-04T10:00:00Z","merchant":"Supermercado Central","merchant_category":"mercado","channel":"pos","location":"Belo Horizonte-BR"}'
TOKEN=$(curl -s -X POST localhost/api/v1/auth/token | python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')
AUTH="Authorization: Bearer $TOKEN"
curl -s localhost/api/v1/predict -H 'Content-Type: application/json' -H "$AUTH" -d "$TX"
curl -s localhost/api/v1/lotes -H 'Content-Type: application/json' -H "$AUTH" -d '{"lote_id":"k8s-1","transacoes":['"$TX"']}'
kubectl -n fraud-guard exec predicoes-db-0 -- psql -U predicoes -d predicoes \
     -c 'select lote_id, transaction_id, decision, risk_score from predicoes'
```

**HPA.** Em um terminal, `kubectl -n fraud-guard get hpa inference -w`. Em
outro, rode a carga pelo Ingress (com muitas contas, para não cair no cache):

```sh
python tools/loadgen_lotes.py --url http://localhost --modo predict \
       --total 20000 --concurrency 16 --contas 100000
kubectl -n fraud-guard top pods
```

As réplicas sobem de 2 até 5 enquanto a CPU passa de 60% e voltam a 2 cerca
de 2 min depois que a carga acaba.

**Resiliência:**

```sh
kubectl -n fraud-guard delete pod -l app=inference          # Deployment recria
kubectl -n fraud-guard scale deploy/cache --replicas=0       # inferência fica NotReady;
curl -s localhost/api/v1/predict -H 'Content-Type: application/json' -H "$AUTH" -d "$TX"  # gateway usa fallback-rule-v1
kubectl -n fraud-guard scale deploy/cache --replicas=1
kubectl -n fraud-guard delete pod predicoes-db-0             # dados ficam no PVC
```

### Problemas comuns

- **Pod em `ErrImagePull`:** a imagem não foi carregada no nó (passo 2) ou a
  tag mudou. Confira com
  `docker exec fraud-guard-control-plane crictl images | grep fraud`.
- **HPA com `<unknown>`:** o metrics-server ainda está subindo (cerca de
  1 min) ou falta o `--kubelet-insecure-tls`.
- **Porta 80 ocupada no host:** mude `hostPort` em `k8s/kind-config.yaml` (ex.:
  8081) e recrie o cluster.
- **Pouca memória:** o conjunto usa cerca de 1,8 GB dentro do Docker, mais o
  plano de controle do kind. Use uma máquina com **8 GB de RAM ou mais**. Num
  notebook de 4 GB o apiserver não responde a tempo e os componentes do
  cluster reiniciam em loop. Alternativa: GitHub Codespaces (4 núcleos /
  16 GB), onde docker, kind e kubectl funcionam do mesmo jeito.
- **controller-manager/scheduler reiniciando** ("leaderelection lost"): é a
  mesma falta de recurso. O `kind-config.yaml` já desliga a eleição de líder,
  que não faz sentido com um nó só.

## Marcos

| Marco | Entrega | Tag |
|---|---|---|
| Checkpoint 1 (Semana 10) | Proposta de arquitetura (1 página + diagrama) | `checkpoint-1` |
| Checkpoint 2 (Semana 14) | Serviços rodando no Docker Compose | `checkpoint-2` |
| Entrega final (Semana 19) | Código, manifestos, relatório e demonstração | `entrega-final` |
