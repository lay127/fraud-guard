# Projeto Integrador — Roteiro de Demonstração (reprodutível)

## Preparação do ambiente

**Pré-requisitos:** Docker, kind, kubectl, helm, make, Python 3 e, de preferência, 8 GB de RAM ou mais. Sem `make`, seguir os comandos equivalentes do README, seção Kubernetes. As portas 80, 3000, 8081 e 16686 devem estar livres.

```bash
git clone https://github.com/lay127/fraud-guard.git && cd fraud-guard
git checkout entrega-final
cp .env.example .env      # usado pelo docker compose build
make k8s-up               # cluster, imagens, addons e aplicação
make k8s-test             # testes de fumaça: tudo deve dar [OK]
```

**Se o cluster já existir** (por exemplo, de uma tentativa anterior), não rode `kind create cluster`: ele falha com "node(s) already exist". Com `make`, o `make k8s-up` pula a criação sozinho. Sem `make`, use o cluster existente, ou recrie-o do zero:

```bash
kind get clusters                       # deve listar fraud-guard
kubectl config use-context kind-fraud-guard
# Para recomeçar do zero:
kind delete cluster --name fraud-guard && kind create cluster --config k8s/kind-config.yaml
```

Todos os passos usam o **mesmo terminal** (chamado A), na raiz do repositório:

```bash
export GW=http://localhost
kubectl config set-context --current --namespace=fraud-guard

# Dados novos a cada execução, para não cair no cache nem em lote já recebido
export RUN=$(date +%s)
export LOTE=demo-$RUN
mktx() { python3 -c 'import json,sys
i,a,v = sys.argv[1:]
print(json.dumps(dict(transaction_id=i, account_id=a, amount=float(v),
  timestamp="2026-12-14T10:00:00Z", merchant="Supermercado Central",
  merchant_category="mercado", channel="pos", location="Belo Horizonte-BR")))' "$@"; }

mktx tx-auth-$RUN acc-auth-$RUN 250 > tx-auth.json
mktx tx-$RUN acc-$RUN 320 > tx.json
printf '{"lote_id":"%s","transacoes":[%s,%s]}' $LOTE \
  "$(mktx l1-$RUN acc-l1-$RUN 90)" "$(mktx l2-$RUN acc-l2-$RUN 7000)" > lote.json

# Grafana e Jaeger não passam pelo Ingress
kubectl port-forward svc/grafana 3000:3000 >/dev/null &
kubectl port-forward svc/jaeger 16686:16686 >/dev/null &
```

## Roteiro

<table>
<tr><th>#</th><th>Passo</th><th>Comando e resultado esperado</th><th>Quem conduz</th></tr>
<tr valign="top"><td>1</td><td>Arquitetura implementada (diagrama)</td><td>

```mermaid
flowchart LR
  C[Cliente] --> I[Ingress Traefik] --> G[Gateway + JWT]
  G -->|síncrono| F[Inference x2 a 5]
  F --> R[(Redis)]
  G -->|lote| A[API de transações]
  A --> TDB[(db_transacoes)]
  A --> K[[Kafka]]
  K --> W[Worker x2]
  W --> F
  W --> PDB[(db_predicoes)]
  W -.falhas.-> D[[DLQ]]
```

Caminho síncrono: gateway, inference e Redis. Caminho assíncrono: gateway, API, Kafka, worker e banco. O worker também chama a inference, e o que falha vai para a DLQ.

</td><td>Layla</td></tr>
<tr valign="top"><td>2</td><td>Sistema no ar (<code>kubectl get pods,svc,hpa</code>)</td><td>

```bash
kubectl get pods,svc,hpa,ingress
```

Esperado: pods `Running` e `Ready`, o Job `kafka-init` como `Completed`, e o HPA `inference` (2 a 5) com a CPU preenchida, não `<unknown>`.

</td><td>Alice</td></tr>
<tr valign="top"><td>3</td><td>Requisição sem token rejeitada (401) e com token aceita</td><td>

```bash
curl -i $GW/api/v1/predict -H 'Content-Type: application/json' -d @tx-auth.json

export TOKEN=$(curl -s -X POST $GW/api/v1/auth/token \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')
export AUTH="Authorization: Bearer $TOKEN"

curl -i $GW/api/v1/predict -H "$AUTH" -H 'Content-Type: application/json' -d @tx-auth.json
```

Esperado: a primeira chamada retorna **401** e a última, **200** com a decisão. O `/api/v1/auth/token` é um emissor de teste, que entrega token a quem pedir.

</td><td>Glória</td></tr>
<tr valign="top"><td>4</td><td>Predição síncrona e repetição servida pelo cache</td><td>

```bash
for i in 1 2; do
  curl -s $GW/api/v1/predict -H "$AUTH" -H 'Content-Type: application/json' \
    -d @tx.json; echo
done
K=$(kubectl exec deploy/cache -- redis-cli --scan --pattern 'predicao:*' | head -1)
kubectl exec deploy/cache -- redis-cli TTL "$K"
```

Esperado: 1ª resposta com `"cached": false`, 2ª com `"cached": true` e o mesmo `risk_score`. O TTL mostra os segundos restantes de uma chave do cache (máximo 300).

</td><td>Glória</td></tr>
<tr valign="top"><td>5</td><td>Lote assíncrono: broker, worker e histórico no banco</td><td>

```bash
curl -i $GW/api/v1/lotes -H "$AUTH" -H 'Content-Type: application/json' -d @lote.json
sleep 5
kubectl logs deploy/api --tail=-1 | grep "lote_publicado lote=$LOTE"
kubectl logs -l app=worker --tail=-1 --prefix | grep "lote_concluido lote=$LOTE"
kubectl exec predicoes-db-0 -- psql -U predicoes -d predicoes -c \
  "select transaction_id, decision, risk_score from predicoes where lote_id='$LOTE'"
```

Esperado: **202** `publicado`; o log da API mostra a publicação no Kafka, o do worker mostra partição e offset consumidos, e o banco tem **2 linhas**.

</td><td>Alice</td></tr>
<tr valign="top"><td>6</td><td>Mensagem reentregue sem duplicar resultado (idempotência)</td><td>

Entrega a mesma mensagem de novo, direto no tópico do Kafka, para o worker processá-la outra vez:

```bash
ver() { kubectl exec predicoes-db-0 -- psql -U predicoes -d predicoes -c \
  "select kafka_partition, kafka_offset, processado_em,
     (select count(*) from predicoes where lote_id='$LOTE') as predicoes
   from lotes_processados where lote_id='$LOTE'"; }
ver
kubectl exec -i kafka-0 -- sh -c "KAFKA_HEAP_OPTS=-Xmx64m \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic transacoes.lote" < lote.json
sleep 5
ver
```

Esperado: `processado_em` avança (a mensagem foi consumida de novo) e `predicoes` continua **2**. Na entrada HTTP, reenviar o mesmo lote também é recusado:

```bash
curl -i $GW/api/v1/lotes -H "$AUTH" -H 'Content-Type: application/json' -d @lote.json
```

Esperado: **200** `ja_recebido`.

</td><td>Alice</td></tr>
<tr valign="top"><td>7</td><td>Mecanismo de coordenação: só uma instância executa a tarefa</td><td>

Cada réplica do worker disputa um `pg_try_advisory_lock` no PostgreSQL; só quem obtém o lock (o líder) roda a agregação periódica (a cada 15 s) e registra cada execução em `execucoes_agregacao`.

```bash
# 1. Três réplicas: 1 líder e 2 seguidores
kubectl scale deploy/worker --replicas=3
kubectl rollout status deploy/worker
kubectl logs -l app=worker -c worker --tail=-1 --prefix \
  | grep -E "coordenacao_lider_eleito|coordenacao_seguidor_aguardando"

# 2. Prova no banco: as execuções vêm de uma instância por vez, sem sobreposição
agreg() { kubectl exec predicoes-db-0 -- psql -U predicoes -d predicoes -c \
  "select instancia, count(*), min(inicio), max(fim)
     from execucoes_agregacao group by 1 order by 3"; }
sleep 20; agreg

# 3. Failover: derruba o líder atual (o pod que fez a última execução)
LIDER=$(kubectl exec predicoes-db-0 -- psql -U predicoes -d predicoes -tAc \
  "select instancia from execucoes_agregacao order by fim desc limit 1")
echo "Líder atual: $LIDER"
kubectl delete pod "$LIDER"

# 4. Outra réplica assume o lock no ciclo seguinte (até ~15 s)
sleep 20
kubectl logs -l app=worker -c worker --since=1m --prefix | grep coordenacao_lider_eleito
agreg
```

Esperado: no item 1, **uma** linha `coordenacao_lider_eleito` e **duas** `coordenacao_seguidor_aguardando`. Na consulta, cada instância aparece num intervalo de tempo próprio: os intervalos `min(inicio)`–`max(fim)` não se sobrepõem. Depois de apagar o líder, outro pod registra `coordenacao_lider_eleito` (medido entre 1 e 15 s) e passa a aparecer na consulta, com `min(inicio)` depois do `max(fim)` do líder antigo. O pod recriado entra como seguidor, então continua havendo um único líder.

</td><td>Layla</td></tr>
<tr valign="top"><td>8</td><td>Carga com gerador nomeado e HPA aumentando réplicas</td><td>

Gerador de carga: `tools/loadgen_lotes.py`. Abrir o painel `http://localhost:3000/d/fraudguard-obs` e dois novos terminais na raiz do repositório.

```bash
# Terminal B
kubectl get hpa inference -n fraud-guard -w

# Terminal C (deixar rodando durante o passo 9)
python3 tools/loadgen_lotes.py --url http://localhost --modo predict \
  --total 20000 --concurrency 16 --contas 100000
```

Esperado: a CPU passa de 60% e as réplicas sobem de 2 em direção a 5, no terminal B e no painel de réplicas. A redução só começa cerca de 2 min após o fim da carga.

</td><td>Layla</td></tr>
<tr valign="top"><td>9</td><td>Derrubar um pod e mostrar a recuperação</td><td>

Com a carga do passo 8 ainda rodando, no terminal A:

```bash
kubectl delete $(kubectl get pod -l app=inference -o name | head -1) --wait=false
kubectl get pods -l app=inference -w      # Ctrl+C quando o novo pod estiver Ready
```

Esperado: um pod novo é criado e fica `Ready`. No Grafana, acompanhar a latência p95, que pode oscilar; com as demais réplicas e o retry, pode não haver erro algum. Depois, interromper a carga no terminal C com `Ctrl+C`.

</td><td>Layla</td></tr>
<tr valign="top"><td>10</td><td>Falha de dependência: circuit breaker, retry ou timeout em ação</td><td>

Com a inference fora, o `/readyz` do gateway falha e em cerca de 15 s ele sai do Ingress. Por isso este passo acessa o pod do gateway direto, por `port-forward`, **aberto antes** de derrubar a inference.

```bash
kubectl port-forward deploy/gateway 8081:8000 >/dev/null &
sleep 2

kubectl scale deploy/inference --replicas=0
kubectl wait --for=delete pod -l app=inference --timeout=60s

for i in 1 2 3 4 5; do curl -s -w '  %{time_total}s\n' \
  http://localhost:8081/api/v1/predict -H "$AUTH" -H 'Content-Type: application/json' \
  -d @tx.json; done
kubectl logs deploy/gateway --since=1m | grep circuit_breaker
```

Esperado: `"model_version": "fallback-rule-v1"` nas 5. As primeiras demoram por causa dos retries; depois do log `from=closed to=open`, a resposta é quase imediata.

Recuperação:

```bash
kubectl scale deploy/inference --replicas=2
kubectl rollout status deploy/inference
sleep 15    # reset do circuit breaker
curl -s http://localhost:8081/api/v1/predict -H "$AUTH" \
  -H 'Content-Type: application/json' -d @tx.json; echo
kubectl logs deploy/gateway --since=1m | grep circuit_breaker
```

Esperado: `from=open to=half-open` e `from=half-open to=closed`. O circuito só fecha quando chega uma requisição, não sozinho.

</td><td>Glória</td></tr>
<tr valign="top"><td>11</td><td>Dashboard Grafana e um trace distribuído</td><td>

```bash
ID=tx-trace-$(date +%s)
curl -s $GW/api/v1/predict -H "$AUTH" -H 'Content-Type: application/json' \
  -d "$(mktx $ID acc-$ID 150)"; echo
sleep 6
kubectl logs -l app=inference --tail=-1 --prefix | grep "tx=$ID "
```

Grafana: `http://localhost:3000/d/fraudguard-obs` (taxa, erros/fallback, latência p50/p95, réplicas). O painel de erros mostra tudo que não é `200`, inclusive os `202` de lote.

Copie o `trace_id` da linha do log e abra `http://localhost:16686/trace/<trace_id>`: o trace mostra gateway → inference.

</td><td>Glória</td></tr>
<tr valign="top"><td>12</td><td>Segredos fora do código (Secret/.env)</td><td>

```bash
kubectl get secret
git check-ignore -v .env k8s/secret.env
git ls-files | grep -E 'env(\.example)?$'
git grep -niI password -- k8s docker-compose.yml
```

Esperado: o Secret `fraud-guard-secrets-<hash>` existe; `.env` e `k8s/secret.env` são ignorados; só os `*.example` (valores de desenvolvimento) são versionados; aplicações e bancos leem senhas de Secret ou variável. **Exceção:** o Grafana tem `admin`/`admin` em `k8s/observability/grafana.yaml`.

</td><td>Alice</td></tr>
</table>

## Encerramento

```bash
kill $(jobs -p) 2>/dev/null           # encerra os port-forwards
rm tx-auth.json tx.json lote.json
make k8s-down                         # apaga o cluster
```
