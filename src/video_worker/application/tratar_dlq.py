"""Consumidor da DLQ de jobs (fiapx-video-api#24, recomendação do épico #20).

Uma mensagem só chega à DLQ depois de esgotar o ``maxReceiveCount`` da fila de jobs.
Sem este consumidor, o vídeo ficaria preso em ``NA_FILA``/``PROCESSANDO`` e o usuário
nunca seria avisado. Para cada mensagem:

- se o zip já existe (o job terminou, mas a mensagem não foi apagada), republica
  ``VideoProcessado``;
- senão, publica ``VideoFalhou`` com ``TENTATIVAS_ESGOTADAS``;
- e apaga a mensagem da DLQ.

Se o próprio tratamento falhar (inclusive a consulta ao zip), a mensagem não é
apagada: volta à DLQ com espera crescente (ADR-0003 §5). Publicar ``VideoFalhou``
sem saber se o zip existe poderia deixar em ``ERRO`` um vídeo que terminou.

Mensagem fora do contrato não tem a quem avisar: fica na DLQ para análise, escondida
pelo máximo de visibilidade do SQS (12 h) para não ser relida a todo instante.
"""

import logging
import threading

from video_worker.application.correlacao import correlacao
from video_worker.application.idempotencia import frames_do_zip_existente
from video_worker.application.portas import (
    ArmazenamentoDeArquivos,
    Fila,
    Mensagem,
    MetricasDeProcessamento,
    PublicadorDeEventos,
    SemMetricas,
)
from video_worker.domain.erros import CodigoDeErro
from video_worker.domain.eventos import (
    MensagemInvalida,
    SolicitacaoDeProcessamento,
    video_falhou,
    video_processado,
)
from video_worker.domain.video import chave_zip

logger = logging.getLogger(__name__)

VISIBILIDADE_MAXIMA_S = 43_200
ESPERA_APOS_ERRO_S = 5.0
BACKOFF_INICIAL_S = 60


class TratadorDaDlq:
    def __init__(
        self,
        dlq: Fila,
        publicador: PublicadorDeEventos,
        armazenamento: ArmazenamentoDeArquivos,
        espera_long_polling_s: int = 20,
        metricas: MetricasDeProcessamento | None = None,
    ) -> None:
        self._dlq = dlq
        self._metricas = metricas or SemMetricas()
        self._publicador = publicador
        self._armazenamento = armazenamento
        self._espera_s = espera_long_polling_s

    def executar(self, parar: threading.Event) -> None:
        logger.info("consumo da DLQ iniciado")
        while not parar.is_set():
            try:
                mensagens = self._dlq.receber(10, self._espera_s)
            except Exception:
                logger.exception("falha ao receber da DLQ; nova tentativa em instantes")
                parar.wait(ESPERA_APOS_ERRO_S)
                continue
            for mensagem in mensagens:
                if parar.is_set():
                    break  # volta sozinha quando a visibilidade expirar
                self.tratar(mensagem)
        logger.info("consumo da DLQ encerrado")

    def tratar(self, mensagem: Mensagem) -> None:
        contexto: dict[str, object] = {"message_id": mensagem.message_id, "fila": "dlq"}
        try:
            solicitacao = SolicitacaoDeProcessamento.do_json(mensagem.corpo)
        except MensagemInvalida as erro:
            logger.error(
                "mensagem fora do contrato na DLQ; mantida para análise",
                extra={**contexto, "erro": str(erro), "corpo": mensagem.corpo[:500]},
            )
            self._esconder(mensagem, contexto)
            return
        contexto["video_id"] = solicitacao.video_id
        contexto["user_id"] = solicitacao.user_id
        contexto["event_id"] = solicitacao.event_id
        with correlacao(
            video_id=solicitacao.video_id,
            user_id=solicitacao.user_id,
            event_id=solicitacao.event_id,
        ):
            self._tratar_solicitacao(mensagem, solicitacao, contexto)

    def _tratar_solicitacao(
        self,
        mensagem: Mensagem,
        solicitacao: SolicitacaoDeProcessamento,
        contexto: dict[str, object],
    ) -> None:
        destino = chave_zip(solicitacao.user_id, solicitacao.video_id)
        try:
            frames = frames_do_zip_existente(self._armazenamento, destino)
            if frames is not None:
                self._publicador.publicar(video_processado(solicitacao, destino, frames))
                logger.info("zip já existia; VideoProcessado republicado pela DLQ", extra=contexto)
            else:
                self._publicador.publicar(
                    video_falhou(solicitacao, CodigoDeErro.TENTATIVAS_ESGOTADAS)
                )
                self._metricas.video_falhou(
                    solicitacao.video_id, str(CodigoDeErro.TENTATIVAS_ESGOTADAS)
                )
                logger.warning(
                    "tentativas esgotadas; VideoFalhou publicado",
                    extra={**contexto, "tentativa": mensagem.tentativa},
                )
            self._dlq.apagar(mensagem)
        except Exception:
            # Não apaga: a mensagem continua na DLQ e volta mais tarde, cada vez mais espaçada.
            espera = min(BACKOFF_INICIAL_S * 2 ** (mensagem.tentativa - 1), VISIBILIDADE_MAXIMA_S)
            logger.exception(
                "falha ao tratar mensagem da DLQ; nova tentativa mais tarde",
                extra={**contexto, "proxima_tentativa_s": espera},
            )
            self._adiar(mensagem, espera, contexto)

    def _esconder(self, mensagem: Mensagem, contexto: dict[str, object]) -> None:
        self._adiar(mensagem, VISIBILIDADE_MAXIMA_S, contexto)

    def _adiar(self, mensagem: Mensagem, segundos: int, contexto: dict[str, object]) -> None:
        try:
            self._dlq.alterar_visibilidade(mensagem, segundos)
        except Exception:
            logger.warning("falha ao adiar mensagem da DLQ", extra=contexto, exc_info=True)
