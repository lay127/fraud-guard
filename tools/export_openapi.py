"""Exporta o contrato síncrono (OpenAPI 3) dos serviços HTTP para docs/openapi/.

    python tools/export_openapi.py           # (re)gera docs/openapi/*.json
    python tools/export_openapi.py --check   # falha se os arquivos estiverem desatualizados (CI)

Precisa das dependências dos serviços instaladas (pip install -r services/<svc>/requirements.txt).
Não abre conexão com Redis, Kafka nem PostgreSQL: só importa o app e lê app.openapi().
"""

import argparse
import importlib
import json
import os
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
SAIDA = RAIZ / "docs" / "openapi"
SERVICOS = ("gateway", "inference", "api")

# Variáveis obrigatórias na importação; valores fictícios (nada é conectado).
os.environ.setdefault("DATABASE_URL", "postgresql://openapi:openapi@localhost:5432/openapi")
os.environ.setdefault("LOG_LEVEL", "WARNING")


def gerar(servico: str) -> str:
    pasta = str(RAIZ / "services" / servico)
    # Todos os serviços têm app.py/jsonlog.py: limpa o cache de módulos entre um e outro.
    for nome in ("app", "jsonlog"):
        sys.modules.pop(nome, None)
    sys.path.insert(0, pasta)
    try:
        modulo = importlib.import_module("app")
        return json.dumps(modulo.app.openapi(), indent=2, ensure_ascii=False, sort_keys=True) + "\n"
    finally:
        sys.path.remove(pasta)


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--check", action="store_true", help="só verifica; não escreve")
    args = p.parse_args()

    SAIDA.mkdir(parents=True, exist_ok=True)
    desatualizados = []
    for servico in SERVICOS:
        conteudo = gerar(servico)
        destino = SAIDA / f"{servico}.json"
        atual = destino.read_text(encoding="utf-8") if destino.exists() else None
        if args.check:
            if atual != conteudo:
                desatualizados.append(destino.relative_to(RAIZ))
        else:
            destino.write_text(conteudo, encoding="utf-8")
            print(f"{destino.relative_to(RAIZ)} ok")

    if desatualizados:
        print("OpenAPI desatualizado (rode: python tools/export_openapi.py):")
        for d in desatualizados:
            print(f"  - {d}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
