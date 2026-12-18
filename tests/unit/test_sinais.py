import os
import signal
import sys
import threading

import pytest

from video_worker.adapters.sinais import instalar_tratador_de_desligamento


@pytest.fixture(autouse=True)
def restaurar_sinais() -> object:
    originais = {s: signal.getsignal(s) for s in (signal.SIGTERM, signal.SIGINT)}
    yield
    for numero, tratador in originais.items():
        signal.signal(numero, tratador)


@pytest.mark.skipif(sys.platform == "win32", reason="SIGTERM entregue por os.kill só em POSIX")
def test_sigterm_marca_o_pedido_de_desligamento() -> None:
    parar = threading.Event()
    instalar_tratador_de_desligamento(parar)

    os.kill(os.getpid(), signal.SIGTERM)

    assert parar.wait(timeout=2)


@pytest.mark.parametrize("sinal", [signal.SIGTERM, signal.SIGINT])
def test_tratador_marca_o_evento_e_ignora_repeticao(sinal: signal.Signals) -> None:
    parar = threading.Event()
    instalar_tratador_de_desligamento(parar)
    tratador = signal.getsignal(sinal)
    assert callable(tratador)

    tratador(sinal, None)
    tratador(sinal, None)

    assert parar.is_set()
