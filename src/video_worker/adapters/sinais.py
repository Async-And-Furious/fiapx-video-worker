"""Tradução de SIGTERM/SIGINT em um pedido de desligamento limpo."""

import logging
import signal
import threading
from types import FrameType

logger = logging.getLogger(__name__)


def instalar_tratador_de_desligamento(parar: threading.Event) -> None:
    """Marca ``parar`` no primeiro SIGTERM ou SIGINT.

    O Kubernetes envia SIGTERM e espera ``terminationGracePeriodSeconds`` antes do
    SIGKILL. O processo principal observa ``parar`` e encerra dentro desse prazo.
    """

    def _tratar(numero: int, _frame: FrameType | None) -> None:
        nome = signal.Signals(numero).name
        if parar.is_set():
            logger.info(
                "sinal repetido ignorado; desligamento já em andamento", extra={"sinal": nome}
            )
            return
        logger.info("desligamento solicitado", extra={"sinal": nome})
        parar.set()

    signal.signal(signal.SIGTERM, _tratar)
    signal.signal(signal.SIGINT, _tratar)
