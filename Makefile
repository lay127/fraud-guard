# FraudGuard no Kubernetes local (kind). Requer: docker, kind, kubectl, helm.
# Sem make (ex.: Windows), os mesmos comandos estão no README, seção Kubernetes.
#
#   make k8s-up        # tudo: cluster + imagens + addons + aplicação
#   make k8s-test      # testes de fumaça (fluxos síncrono, assíncrono e DLQ)
#   make k8s-hpa-test  # carga para ver o HPA escalar
#   make k8s-down      # apaga o cluster

CLUSTER   ?= fraud-guard
NS        ?= fraud-guard
VERSION   ?= 0.1.0
SERVICES  := inference gateway api worker
BASE_URL  ?= http://localhost
PYTHON    ?= python3

.PHONY: k8s-up k8s-cluster k8s-build k8s-load k8s-addons k8s-secret k8s-deploy \
        k8s-wait k8s-status k8s-test k8s-hpa-test k8s-down

k8s-up: k8s-cluster k8s-build k8s-load k8s-addons k8s-deploy k8s-wait k8s-status

k8s-cluster:
	kind get clusters | grep -qx $(CLUSTER) || kind create cluster --config k8s/kind-config.yaml

k8s-build:
	docker compose build $(SERVICES)

# Importa as imagens direto no containerd do nó, por streaming. Faz o mesmo
# que "kind load docker-image", mas gasta bem menos RAM no host (o kind load
# esgotou a memória numa máquina de 4 GB).
k8s-load:
	docker save $(foreach s,$(SERVICES),fraud-guard/$(s):$(VERSION)) | \
	  docker exec -i $(CLUSTER)-control-plane ctr -n k8s.io images import --all-platforms -

k8s-addons:
	kubectl apply -k k8s/addons/metrics-server
	helm repo add traefik https://traefik.github.io/charts --force-update
	helm upgrade --install traefik traefik/traefik --version 43.2.0 -n traefik --create-namespace \
	     -f k8s/addons/traefik-values.yaml --wait

k8s-secret:
	test -f k8s/secret.env || cp k8s/secret.env.example k8s/secret.env

k8s-deploy: k8s-secret
	kubectl apply -k k8s/

k8s-wait:
	kubectl -n $(NS) rollout status statefulset/kafka --timeout=300s
	kubectl -n $(NS) wait --for=condition=complete job/kafka-init --timeout=300s
	for d in cache inference gateway api worker; do \
	  kubectl -n $(NS) rollout status deployment/$$d --timeout=300s; done

k8s-status:
	kubectl -n $(NS) get pods,svc,ingress,hpa,pvc

k8s-test:
	BASE_URL=$(BASE_URL) NS=$(NS) sh tools/k8s_smoke.sh

k8s-hpa-test:
	$(PYTHON) tools/loadgen_lotes.py --url $(BASE_URL) --modo predict --total 20000 \
	     --concurrency 16 --contas 100000 &
	kubectl -n $(NS) get hpa inference -w

k8s-down:
	kind delete cluster --name $(CLUSTER)
