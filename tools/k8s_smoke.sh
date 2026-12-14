#!/bin/sh
# Testes de fumaça do FraudGuard no Kubernetes (via Ingress).
#   sh tools/k8s_smoke.sh            (ou: make k8s-test)
# Variáveis: BASE_URL (padrão http://localhost), NS (padrão fraud-guard).
set -u
BASE_URL="${BASE_URL:-http://localhost}"
NS="${NS:-fraud-guard}"
RUN="smoke-$(date +%s)"
PASS=0
FAIL=0

ok()   { PASS=$((PASS + 1)); echo "  [OK]   $*"; }
fail() { FAIL=$((FAIL + 1)); echo "  [FALHA] $*"; }
check() { # check "descrição" "texto" "padrão"
  if printf '%s' "$2" | grep -q "$3"; then ok "$1"; else fail "$1 -> $2"; fi
}

TX="{\"transaction_id\":\"$RUN-tx\",\"account_id\":\"$RUN-acc\",\"amount\":250.0,\"timestamp\":\"2026-12-04T10:00:00Z\",\"merchant\":\"Supermercado Central\",\"merchant_category\":\"mercado\",\"channel\":\"pos\",\"location\":\"Belo Horizonte-BR\"}"

echo "== 1. Pods prontos no namespace $NS"
NOT_READY=$(kubectl -n "$NS" get pods --no-headers | grep -v Completed | awk '{split($2,a,"/"); if (a[1]!=a[2] || $3!="Running") print $1}')
if [ -z "$NOT_READY" ]; then ok "todos os pods Running/Ready"; else fail "pods não prontos: $NOT_READY"; fi
check "Job kafka-init concluído" "$(kubectl -n "$NS" get job kafka-init -o jsonpath='{.status.succeeded}')" "1"

echo "== 2. Ingress -> gateway"
check "GET /readyz pelo Ingress" "$(curl -s "$BASE_URL/readyz")" '"ready"'

echo "== 3. JWT e fluxo síncrono (gateway -> inferência -> Redis)"
S0=$(curl -s -o /dev/null -w '%{http_code}' "$BASE_URL/api/v1/predict" -H 'Content-Type: application/json' -d "$TX")
check "predição sem token -> 401" "$S0" '^401$'
TOKEN=$(curl -s -X POST "$BASE_URL/api/v1/auth/token" -H 'Content-Type: application/json' -d '{"client_id":"smoke"}' \
        | sed -n 's/.*"access_token": *"\([^"]*\)".*/\1/p')
check "token de teste emitido" "$TOKEN" '.'
AUTH="Authorization: Bearer $TOKEN"
R1=$(curl -s "$BASE_URL/api/v1/predict" -H 'Content-Type: application/json' -H "$AUTH" -d "$TX")
check "1ª predição devolve decisão" "$R1" '"decision"'
check "1ª predição não veio do cache" "$R1" '"cached": *false'
R2=$(curl -s "$BASE_URL/api/v1/predict" -H 'Content-Type: application/json' -H "$AUTH" -d "$TX")
check "2ª predição veio do cache" "$R2" '"cached": *true'

echo "== 4. Fluxo assíncrono (gateway -> api -> Kafka -> worker -> db_predicoes)"
LOTE="{\"lote_id\":\"$RUN\",\"transacoes\":[$TX]}"
S1=$(curl -s -o /dev/null -w '%{http_code}' "$BASE_URL/api/v1/lotes" -H 'Content-Type: application/json' -H "$AUTH" -d "$LOTE")
check "POST lote -> 202" "$S1" '^202$'
B2=$(curl -s -w ' HTTP%{http_code}' "$BASE_URL/api/v1/lotes" -H 'Content-Type: application/json' -H "$AUTH" -d "$LOTE")
check "reenvio idempotente -> 200 ja_recebido" "$B2" 'ja_recebido.*HTTP200'
N=0
for _ in $(seq 1 30); do
  N=$(kubectl -n "$NS" exec predicoes-db-0 -- sh -c \
      "psql -U \"\$POSTGRES_USER\" -d predicoes -tAc \"select count(*) from predicoes where lote_id='$RUN'\"" 2>/dev/null | tr -d '[:space:]')
  [ "${N:-0}" -ge 1 ] 2>/dev/null && break
  sleep 2
done
check "predição do lote gravada no db_predicoes" "${N:-0}" '^[1-9]'
T=$(kubectl -n "$NS" exec transacoes-db-0 -- sh -c \
    "psql -U \"\$POSTGRES_USER\" -d transacoes -tAc \"select status from lotes where lote_id='$RUN'\"" 2>/dev/null)
check "lote registrado como publicado no db_transacoes" "$T" 'publicado'

echo "== 5. DLQ (mensagem inválida publicada direto no tópico)"
kubectl -n "$NS" exec kafka-0 -- sh -c \
  "echo '{\"lote_id\":\"$RUN-invalido\"}' | KAFKA_HEAP_OPTS=-Xmx64m /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic transacoes.lote" >/dev/null 2>&1
D=$(kubectl -n "$NS" exec kafka-0 -- sh -c \
  "KAFKA_HEAP_OPTS=-Xmx64m /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic transacoes.lote.dlq --from-beginning --timeout-ms 20000 2>/dev/null")
check "mensagem inválida chegou à DLQ" "$D" "$RUN-invalido"

echo "== 6. Configuração e segredos"
check "ConfigMap montado (MODEL_VERSION)" "$(kubectl -n "$NS" exec deploy/inference -- printenv MODEL_VERSION)" '.'
check "Secret montado no gateway (JWT_SECRET)" "$(kubectl -n "$NS" exec deploy/gateway -- printenv JWT_SECRET)" '.'
LEAK=$(grep -rlE 'transacoes-dev|predicoes-dev|redis-dev' k8s --include='*.yaml' 2>/dev/null)
if [ -z "$LEAK" ]; then ok "nenhuma senha nos manifestos versionados"; else fail "senha em: $LEAK"; fi

echo "== 7. HPA e metrics-server"
check "HPA da inferência lê a CPU" "$(kubectl -n "$NS" get hpa inference -o jsonpath='{.status.currentMetrics[0].resource.current.averageUtilization}')" '^[0-9]'
check "kubectl top funciona" "$(kubectl -n "$NS" top pods 2>&1)" 'inference'

echo
echo "Resultado: $PASS ok, $FAIL falha(s)"
[ "$FAIL" -eq 0 ]
