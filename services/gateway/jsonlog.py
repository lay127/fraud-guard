"""Logs estruturados em JSON (uma linha por evento) com o identificador do trace.

Cada linha traz: ts, level, service, instance (hostname/pod), logger, msg e,
quando houver um span ativo do OpenTelemetry, trace_id e span_id. Assim o log
de qualquer serviço pode ser cruzado com o trace no Jaeger.

Uso:  from jsonlog import setup_logging; log = setup_logging("gateway")
LOG_FORMAT=text volta ao formato legível (útil só em desenvolvimento).
"""

import json
import logging
import os
import socket
import sys
from datetime import datetime, timezone

try:  # o OpenTelemetry é opcional: sem ele, os campos de trace ficam de fora
    from opentelemetry import trace as otel_trace
except ImportError:  # pragma: no cover
    otel_trace = None

INSTANCE = os.getenv("HOSTNAME") or socket.gethostname()

# Atributos padrão do LogRecord; o que não estiver aqui veio de `extra=` e vai para o JSON.
_RESERVED = set(vars(logging.makeLogRecord({}))) | {"message", "asctime", "taskName"}


def current_trace_ids() -> dict:
    if otel_trace is None:
        return {}
    ctx = otel_trace.get_current_span().get_span_context()
    if not ctx or not ctx.is_valid:
        return {}
    return {"trace_id": format(ctx.trace_id, "032x"), "span_id": format(ctx.span_id, "016x")}


class JsonFormatter(logging.Formatter):
    def __init__(self, service: str):
        super().__init__()
        self.service = service

    def format(self, record: logging.LogRecord) -> str:
        entry = {
            "ts": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "service": self.service,
            "instance": INSTANCE,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        entry.update(current_trace_ids())
        for key, value in record.__dict__.items():
            if key not in _RESERVED and not key.startswith("_"):
                entry[key] = value
        if record.exc_info:
            entry["exc"] = self.formatException(record.exc_info)
        return json.dumps(entry, ensure_ascii=False, default=str)


def setup_logging(service: str) -> logging.Logger:
    handler = logging.StreamHandler(sys.stdout)
    if os.getenv("LOG_FORMAT", "json").lower() == "text":
        handler.setFormatter(logging.Formatter(f"%(asctime)s %(levelname)s [{service}] %(message)s"))
    else:
        handler.setFormatter(JsonFormatter(service))

    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(os.getenv("LOG_LEVEL", "INFO").upper())

    # O uvicorn instala handlers próprios antes de importar o app: redireciona para o root.
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        lg = logging.getLogger(name)
        lg.handlers = []
        lg.propagate = True
    # Bibliotecas muito verbosas em INFO.
    for name in ("aiokafka", "httpx", "httpcore"):
        logging.getLogger(name).setLevel(logging.WARNING)

    return logging.getLogger(service)
