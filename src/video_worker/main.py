"""Processo principal (composition root) do video-worker."""

import logging
import os
import sys
import threading
from collections.abc import Callable, Mapping

from video_worker.adapters.aws import cliente_s3, cliente_sqs
from video_worker.adapters.ffmpeg import ExtratorFfmpeg
from video_worker.adapters.logs import configurar_logs
from video_worker.adapters.observabilidade import (
    MetricasNewRelic,
    encerrar_new_relic,
    iniciar_new_relic,
    tarefa_em_background,
)
from video_worker.adapters.s3 import ArmazenamentoS3
from video_worker.adapters.sinais import instalar_tratador_de_desligamento
from video_worker.adapters.sqs import FilaSqs, PublicadorSqs
from video_worker.application.consumidor import ConsumidorDeJobs, OpcoesDoConsumidor
from video_worker.application.processar_video import ProcessarVideo
from video_worker.application.tratar_dlq import TratadorDaDlq
from video_worker.configuracao import Configuracao, ErroDeConfiguracao
from video_worker.domain.video import LimitesDoVideo

logger = logging.getLogger("video_worker")

# Mínimo para a thread da DLQ sair quando os jobs já gastaram todo o prazo. Com os 90 s do
# prazo, os 10 s após cancelar e até 10 s da New Relic, cabe nos 120 s do Deployment.
ESPERA_MINIMA_DLQ_S = 5.0

SAIDA_OK = 0
SAIDA_CONFIGURACAO_INVALIDA = 2

Executor = Callable[[Configuracao, threading.Event], None]


def montar_e_consumir(config: Configuracao, parar: threading.Event) -> None:
    sqs = cliente_sqs(config.regiao_aws, config.espera_long_polling_s)
    publicador = PublicadorSqs(sqs, config.fila_resultados_url)
    armazenamento = ArmazenamentoS3(cliente_s3(config.regiao_aws), config.bucket)
    metricas = MetricasNewRelic()
    processador = ProcessarVideo(
        armazenamento=armazenamento,
        extrator=ExtratorFfmpeg(timeout_s=config.timeout_ffmpeg_s),
        publicador=publicador,
        limites=LimitesDoVideo(
            duracao_s=config.duracao_maxima_video_s,
            largura=config.largura_maxima_video,
            altura=config.altura_maxima_video,
        ),
        diretorio_temporario=config.diretorio_temporario,
        metricas=metricas,
    )
    consumidor = ConsumidorDeJobs(
        fila=FilaSqs(sqs, config.fila_jobs_url, visibilidade_s=config.visibilidade_s),
        publicador=publicador,
        processador=processador,
        opcoes=OpcoesDoConsumidor(
            concorrencia=config.concorrencia,
            visibilidade_s=config.visibilidade_s,
            intervalo_heartbeat_s=config.intervalo_heartbeat_s,
            espera_long_polling_s=config.espera_long_polling_s,
            prazo_desligamento_s=config.prazo_desligamento_s,
            publicar_iniciado=config.publicar_processamento_iniciado,
        ),
        tarefa=tarefa_em_background,
    )
    tratador_dlq: threading.Thread | None = None
    if config.consumir_dlq:
        tratador = TratadorDaDlq(
            # Sem a visibilidade explícita valeria o padrão da fila (30 s), e outra réplica
            # poderia receber a mesma mensagem no meio do tratamento.
            FilaSqs(sqs, config.fila_jobs_dlq_url, visibilidade_s=config.visibilidade_s),
            publicador,
            armazenamento,
            config.espera_long_polling_s,
            metricas,
        )
        # daemon: se passar do prazo no desligamento, não segura o processo até o SIGKILL.
        tratador_dlq = threading.Thread(
            target=tratador.executar, args=(parar,), name="dlq", daemon=True
        )
        tratador_dlq.start()
    try:
        consumidor.executar(parar)
    finally:
        parar.set()  # se o consumidor sair por erro, o tratador da DLQ também para
        if tratador_dlq is not None:
            tratador_dlq.join(timeout=max(ESPERA_MINIMA_DLQ_S, consumidor.prazo_restante_s))
            if tratador_dlq.is_alive():
                logger.warning(
                    "tratador da DLQ não terminou no prazo; a mensagem volta quando a "
                    "visibilidade expirar"
                )


def main(
    env: Mapping[str, str] | None = None,
    parar: threading.Event | None = None,
    executar: Executor = montar_e_consumir,
) -> int:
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
        executar(config, parar)
    finally:
        encerrar_new_relic()
        logger.info("worker encerrado")
    return SAIDA_OK
