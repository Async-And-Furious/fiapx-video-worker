"""Tradução de SIGTERM/SIGINT em um pedido de desligamento limpo."""

import signal
import threading
from types import FrameType


def instalar_tratador_de_desligamento(parar: threading.Event) -> None:
    """Marca ``parar`` no SIGTERM ou SIGINT.

    O Kubernetes envia SIGTERM e espera ``terminationGracePeriodSeconds`` antes do
    SIGKILL. O processo principal observa ``parar`` e encerra dentro desse prazo.

    O tratador só marca o evento, sem log nem outro I/O: se o sinal chegar enquanto
    a thread principal escreve no stdout, um log aqui dentro levantaria
    ``RuntimeError: reentrant call``. Quem registra o desligamento é a thread
    principal, depois do ``wait``. Um sinal repetido não muda nada.
    """

    def _tratar(_numero: int, _frame: FrameType | None) -> None:
        parar.set()

    signal.signal(signal.SIGTERM, _tratar)
    signal.signal(signal.SIGINT, _tratar)
