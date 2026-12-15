# Demo — vídeo da entrega final

A demonstração da entrega final usa a opção **vídeo de até 10 min** (roteiro_demo.pdf).

## Regras do professor
- Sistema rodando no **Kubernetes (minikube ou kind)**; Compose só para desenvolvimento.
- Cada passo mostra o comando e o resultado, **sem cortes no meio de um passo**.
- **Todas as integrantes conduzem pelo menos um passo** (pode ser narração com voz de cada uma).
- Passos 8 e 9 são o clímax: `kubectl get hpa -w` e latência no Grafana enquanto a carga sobe e um pod cai.

## Conteúdo da pasta
- `roteiro.md` — os 12 passos com comando, resultado esperado e quem conduz.
- `checklist-gravacao.md` — preparação antes de gravar.
- `roteiro-checkpoint2-sala.md` — roteiro da demo em sala do Checkpoint 2 (Docker Compose).
- Link do vídeo: _preencher (YouTube não listado ou Google Drive com acesso por link)_.

## Pré-requisitos para gravar
Só é possível gravar depois que os manifestos K8s, JWT, coordenação, circuit breaker e observabilidade estiverem no repositório. A máquina de gravação precisa de Docker + minikube/kind + kubectl.
