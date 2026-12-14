import io
import json
import logging

from conftest import carregar

jsonlog = carregar("worker", "jsonlog")


def test_linha_json_com_campos_padrao_e_extra():
    fmt = jsonlog.JsonFormatter("teste")
    registro = logging.makeLogRecord(
        {"name": "teste", "levelname": "INFO", "msg": "lote %s ok", "args": ("L1",), "contas": 3}
    )
    linha = json.loads(fmt.format(registro))
    assert linha["msg"] == "lote L1 ok"
    assert linha["service"] == "teste"
    assert linha["level"] == "INFO"
    assert linha["contas"] == 3
    assert "instance" in linha and "ts" in linha


def test_setup_logging_escreve_uma_linha_json_por_evento(capsys):
    log = jsonlog.setup_logging("svc")
    log.info("evento", extra={"chave": "valor"})
    saida = capsys.readouterr().out.strip().splitlines()
    dado = json.loads(saida[-1])
    assert dado["msg"] == "evento" and dado["chave"] == "valor" and dado["service"] == "svc"
