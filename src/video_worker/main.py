"""Processo principal (composition root) do video-worker."""

import logging
import os
import sys
import threading
from collections.abc import Mapping

from video_worker.adapters.logs import configurar_logs
from video_worker.adapters.observabilidade import encerrar_new_relic, iniciar_new_relic
from video_worker.adapters.sinais import instalar_tratador_de_desligamento
from video_worker.configuracao import Configuracao, ErroDeConfiguracao

logger = logging.getLogger("video_worker")

SAIDA_OK = 0
SAIDA_CONFIGURACAO_INVALIDA = 2


def main(env: Mapping[str, str] | None = None, parar: threading.Event | None = None) -> int:
    ambiente = os.environ if env is None else env
    configurar_logs("INFO")
    try:
        config = Configuracao.do_ambiente(ambiente)
    except ErroDeConfiguracao as erro:
        logger.critical("configuração inválida", extra={"erro": str(erro)})
        return SAIDA_CONFIGURACAO_INVALIDA
    configurar_logs(config.nivel_log)

    parar = parar or threading.Event()
    instalar_tratador_de_desligamento(parar)
    iniciar_new_relic(ambiente)
    logger.info(
        "worker iniciado",
        extra={
            "pid": os.getpid(),
            "concorrencia": config.concorrencia,
            "prazo_desligamento_s": config.prazo_desligamento_s,
            "python": sys.version.split()[0],
        },
    )
    try:
        # O consumo da fila entra na fiapx-video-api#22; por ora o processo só aguarda o sinal.
        # wait com timeout: mantém a thread principal responsiva aos sinais em qualquer plataforma.
        while not parar.wait(timeout=1.0):
            pass
        logger.info("desligamento solicitado")
    finally:
        encerrar_new_relic()
        logger.info("worker encerrado")
    return SAIDA_OK
