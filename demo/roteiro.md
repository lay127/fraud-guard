# Roteiro da demonstração — FraudGuard

Comandos assumem namespace `fraud-guard` e Ingress em `http://fraud-guard.local`. **Ajustar** nomes de rota/token após a implementação final.

```bash
export GW=http://fraud-guard.local
```

| # | Passo | Comando e resultado esperado | Quem conduz |
|---|-------|------------------------------|-------------|
| 1 | Arquitetura implementada | Mostrar `docs/arquitetura.png`: caminho síncrono (gateway → inference → Redis) e assíncrono (gateway → api → Kafka → worker → banco). | Layla |
| 2 | Sistema no ar | `kubectl get pods,svc,hpa,ingress -n fraud-guard` → todos `Running/Ready`, HPA da inference listado. | Alice |
| 3 | Sem token = 401; com token = 200 | `curl -i -X POST $GW/api/v1/predict -d @tx.json` → **401**. `TOKEN=$(curl -s -X POST $GW/auth/token ... \| jq -r .access_token)`; repetir com `-H "Authorization: Bearer $TOKEN"` → **200**. | Glória |
| 4 | Predição síncrona + cache | Mesma requisição 2×: 1ª `"cached": false`, 2ª `"cached": true`. Opcional: `kubectl exec` no Redis, `TTL <chave>`. | Glória |
| 5 | Lote assíncrono | `curl -X POST $GW/api/v1/lotes -H "Authorization: Bearer $TOKEN" -d @lote.json` → **202**. `kubectl logs deploy/worker` mostra o processamento; `SELECT * FROM predicoes WHERE lote_id='demo-1'` mostra as linhas. | Alice |
| 6 | Idempotência | Reenviar o mesmo lote → `ja_recebido`; `SELECT count(*)` igual ao anterior (sem duplicar). | Alice |
| 7 | Coordenação | `kubectl scale deploy/worker --replicas=3`; `kubectl logs -l app=worker \| grep lock` → só **uma** réplica adquire o lock e executa a tarefa periódica. | Layla |
| 8 | Carga + HPA | Terminal A: `kubectl get hpa inference -w`. Terminal B: `python tools/loadgen_lotes.py --modo predict --url $GW --total 20000 --concurrency 32`. Réplicas sobem (ex.: 2 → 5). | Layla |
| 9 | Derrubar um pod | Durante a carga: `kubectl delete pod -l app=inference --wait=false` (um pod). `kubectl get pods -w` mostra recriação; Grafana mostra a latência e erros voltando ao normal. | Layla |
| 10 | Falha de dependência | `kubectl scale deploy/inference --replicas=0`; requisições ao gateway retornam `fallback-rule-v1`; log do circuit breaker `OPEN`; voltar réplicas → `CLOSED`. | Glória |
| 11 | Grafana + trace | Dashboard (taxa, erros, latência p95, réplicas). Jaeger: trace gateway → inference; log JSON com o mesmo `trace_id`. | Glória |
| 12 | Segredos fora do código | `kubectl get secret -n fraud-guard`; `git grep -i password` sem valores reais; `.env` no `.gitignore`, `.env.example` versionado. | Alice |

Tempo-alvo: ~50 s por passo (≈ 10 min). Gravar com `asciinema`/OBS, terminal com fonte grande.
