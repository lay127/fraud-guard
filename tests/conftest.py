"""Utilitários dos testes: carrega módulos de cada serviço sem conflito de nomes."""

import importlib.util
import os
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent

os.environ.setdefault("DATABASE_URL", "postgresql://teste:teste@localhost:5432/teste")
# Redis inexistente (porta 1): testa o comportamento degradado sem depender de infraestrutura.
os.environ.setdefault("REDIS_URL", "redis://localhost:1/0")
os.environ.setdefault("CPU_WORK_MS", "0")
# Sem Jaeger nos testes/CI: desliga o SDK do OpenTelemetry (evita erros de exportação).
os.environ.setdefault("OTEL_SDK_DISABLED", "true")


def carregar(servico: str, modulo: str):
    """Importa services/<servico>/<modulo>.py com um nome único (ex.: inference_app)."""
    pasta = RAIZ / "services" / servico
    if str(pasta) not in sys.path:
        sys.path.insert(0, str(pasta))
    nome = f"{servico}_{modulo}"
    if nome in sys.modules:
        return sys.modules[nome]
    spec = importlib.util.spec_from_file_location(nome, pasta / f"{modulo}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[nome] = mod
    spec.loader.exec_module(mod)
    return mod
