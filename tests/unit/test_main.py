import json
import signal
import threading

import pytest

from video_worker import main as modulo_main


@pytest.fixture(autouse=True)
def restaurar_sinais() -> object:
    originais = {s: signal.getsignal(s) for s in (signal.SIGTERM, signal.SIGINT)}
    yield
    for numero, tratador in originais.items():
        signal.signal(numero, tratador)


def test_configuracao_invalida_encerra_com_codigo_2(capsys: pytest.CaptureFixture[str]) -> None:
    codigo = modulo_main.main(env={}, parar=threading.Event())

    assert codigo == modulo_main.SAIDA_CONFIGURACAO_INVALIDA
    log = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert log["message"] == "configuração inválida"
    assert "FILA_JOBS_URL" in log["erro"]


def test_sobe_aguarda_o_sinal_e_encerra_limpo(
    ambiente: dict[str, str], capsys: pytest.CaptureFixture[str]
) -> None:
    parar = threading.Event()
    threading.Timer(0.2, parar.set).start()

    codigo = modulo_main.main(env=ambiente, parar=parar)

    assert codigo == modulo_main.SAIDA_OK
    mensagens = [json.loads(linha)["message"] for linha in capsys.readouterr().out.splitlines()]
    assert "worker iniciado" in mensagens
    assert mensagens[-2:] == ["desligamento solicitado", "worker encerrado"]
