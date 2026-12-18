"""Loop de consumo da fila de jobs com concorrência limitada (fiapx-video-api#22).

- No máximo N jobs ao mesmo tempo, cada um numa thread *daemon*; só busca mensagens
  quando há vaga, e nunca mais do que as vagas livres (até 10, o limite do SQS).
- Durante o job, um *heartbeat* renova a visibilidade da mensagem, para outro pod
  não pegar o mesmo vídeo no meio do caminho.
- A mensagem só é apagada depois de o processador retornar (resultado publicado).
- No desligamento: para de buscar, espera os jobs até o prazo, cancela os que não
  terminaram e devolve as mensagens deles à fila na hora (visibilidade 0), sem
  apagá-las. Um job que ignora o cancelamento não segura o processo: as threads são
  *daemon*, e o ``ThreadPoolExecutor`` não serve aqui porque o interpretador junta as
  threads dele antes de sair.
"""

import contextvars
import logging
import threading
import time
from collections.abc import Callable
from concurrent.futures import FIRST_COMPLETED, Future, wait
from contextlib import AbstractContextManager, nullcontext, suppress
from dataclasses import dataclass
from types import TracebackType

from video_worker.application.correlacao import correlacao
from video_worker.application.portas import (
    LIMITE_SQS_POR_RECEBIMENTO,
    Fila,
    Mensagem,
    ProcessadorDeVideo,
    PublicadorDeEventos,
)
from video_worker.domain.erros import TipoDeErro, classificar_erro
from video_worker.domain.eventos import (
    MensagemInvalida,
    SolicitacaoDeProcessamento,
    processamento_iniciado,
)

logger = logging.getLogger(__name__)

ESPERA_APOS_ERRO_S = 5.0
# Depois de cancelar, quanto ainda esperar os jobs saírem (ffmpeg encerrado, upload ao S3
# em andamento). Somado ao prazo de desligamento, precisa caber no
# terminationGracePeriodSeconds do Deployment.
ESPERA_APOS_CANCELAR_S = 10.0

FabricaDeTarefa = Callable[[str, dict[str, str]], AbstractContextManager[None]]


def _sem_tarefa(_nome: str, _atributos: dict[str, str]) -> AbstractContextManager[None]:
    return nullcontext()


def _contexto_da_mensagem(mensagem: Mensagem) -> dict[str, object]:
    """Ids para log de uma mensagem cujo job não está à mão (devolução, erro inesperado)."""
    contexto: dict[str, object] = {"message_id": mensagem.message_id}
    with suppress(MensagemInvalida):
        contexto["video_id"] = SolicitacaoDeProcessamento.do_json(mensagem.corpo).video_id
    return contexto


@dataclass(frozen=True, slots=True)
class OpcoesDoConsumidor:
    concorrencia: int = 2
    visibilidade_s: int = 300
    intervalo_heartbeat_s: float = 60
    espera_long_polling_s: int = 20
    prazo_desligamento_s: float = 90
    publicar_iniciado: bool = False


class Heartbeat(AbstractContextManager["Heartbeat"]):
    """Renova a visibilidade a cada ``intervalo_heartbeat_s`` enquanto o job roda."""

    def __init__(
        self,
        fila: Fila,
        mensagem: Mensagem,
        opcoes: OpcoesDoConsumidor,
        contexto: dict[str, object],
        abandonar: threading.Event,
    ):
        """``abandonar``: marcado quando o consumidor devolve a mensagem no desligamento.

        A partir daí não renova mais, para não esconder de novo a mensagem devolvida.
        """
        self._fila = fila
        self._mensagem = mensagem
        self._visibilidade_s = opcoes.visibilidade_s
        self._intervalo_s = opcoes.intervalo_heartbeat_s
        self._contexto = contexto
        self._abandonar = abandonar
        self._parar = threading.Event()
        self._thread: threading.Thread | None = None

    def __enter__(self) -> Heartbeat:
        # Thread nova não herda ContextVar: copia o contexto do job (campos de correlação)
        # para que qualquer log do heartbeat saia com video_id, user_id e event_id.
        self._thread = threading.Thread(
            target=contextvars.copy_context().run,
            args=(self._executar,),
            name=f"heartbeat-{self._mensagem.message_id}",
            daemon=True,
        )
        self._thread.start()
        return self

    def __exit__(
        self,
        _tipo: type[BaseException] | None,
        _erro: BaseException | None,
        _tb: TracebackType | None,
    ) -> None:
        self._parar.set()
        if self._thread is not None:
            self._thread.join()

    def _executar(self) -> None:
        while not self._parar.wait(self._intervalo_s):
            if self._abandonar.is_set():
                return
            try:
                self._fila.alterar_visibilidade(self._mensagem, self._visibilidade_s)
                logger.debug(
                    "visibilidade renovada",
                    extra={**self._contexto, "visibilidade_s": self._visibilidade_s},
                )
            except Exception:
                # Sem a renovação a mensagem pode voltar para a fila e ser processada de novo
                # em outro pod; o processamento é idempotente, então só registra.
                logger.warning(
                    "falha ao renovar a visibilidade",
                    extra=self._contexto,
                    exc_info=True,
                )


class ConsumidorDeJobs:
    def __init__(
        self,
        fila: Fila,
        publicador: PublicadorDeEventos,
        processador: ProcessadorDeVideo,
        opcoes: OpcoesDoConsumidor,
        tarefa: FabricaDeTarefa = _sem_tarefa,
    ) -> None:
        self._fila = fila
        self._publicador = publicador
        self._processador = processador
        self._opcoes = opcoes
        self._tarefa = tarefa
        self._cancelar = threading.Event()
        self._abandonar = threading.Event()
        self._em_andamento: dict[Future[None], Mensagem] = {}
        self._trava = threading.Lock()
        self._momento_do_sinal: float | None = None

    @property
    def jobs_em_andamento(self) -> int:
        with self._trava:
            return len(self._em_andamento)

    @property
    def prazo_restante_s(self) -> float:
        """Quanto falta, desde o sinal, do tempo reservado para os jobs saírem."""
        agora = time.monotonic()
        decorrido = agora - (self._momento_do_sinal or agora)
        total = self._opcoes.prazo_desligamento_s + ESPERA_APOS_CANCELAR_S
        return max(0.0, total - decorrido)

    def executar(self, parar: threading.Event) -> None:
        opcoes = self._opcoes
        logger.info(
            "consumo da fila iniciado",
            extra={"concorrencia": opcoes.concorrencia, "visibilidade_s": opcoes.visibilidade_s},
        )
        # O SIGTERM pode chegar no meio de um long polling; o prazo de desligamento conta
        # a partir do sinal, não de quando o loop percebe.
        threading.Thread(
            target=self._registrar_sinal, args=(parar,), name="sinal", daemon=True
        ).start()
        while not parar.is_set():
            vagas = opcoes.concorrencia - self.jobs_em_andamento
            if vagas <= 0:
                self._esperar_uma_vaga()
                continue
            mensagens = self._receber(min(vagas, LIMITE_SQS_POR_RECEBIMENTO), parar)
            for mensagem in mensagens:
                if parar.is_set():
                    self._devolver(mensagem, _contexto_da_mensagem(mensagem))
                    continue
                self._submeter(mensagem)
        self._desligar()
        logger.info("consumo da fila encerrado")

    def _registrar_sinal(self, parar: threading.Event) -> None:
        parar.wait()
        self._momento_do_sinal = time.monotonic()
        # O log sai aqui, e não no tratador do sinal, que não pode fazer I/O.
        logger.info("desligamento solicitado")

    # ---- loop ----

    def _receber(self, maximo: int, parar: threading.Event) -> list[Mensagem]:
        try:
            return self._fila.receber(maximo, self._opcoes.espera_long_polling_s)
        except Exception:
            logger.exception("falha ao receber mensagens; nova tentativa em instantes")
            parar.wait(ESPERA_APOS_ERRO_S)
            return []

    def _esperar_uma_vaga(self) -> None:
        with self._trava:
            em_andamento = set(self._em_andamento)
        wait(em_andamento, timeout=1.0, return_when=FIRST_COMPLETED)

    def _submeter(self, mensagem: Mensagem) -> None:
        futuro: Future[None] = Future()
        futuro.set_running_or_notify_cancel()
        with self._trava:
            self._em_andamento[futuro] = mensagem
        futuro.add_done_callback(self._remover)
        threading.Thread(
            target=self._rodar,
            args=(futuro, mensagem),
            name=f"job-{mensagem.message_id}",
            daemon=True,
        ).start()

    def _rodar(self, futuro: Future[None], mensagem: Mensagem) -> None:
        try:
            self._executar_job(mensagem)
        except BaseException as erro:
            # _executar_job já trata o esperado; o que escapa aqui ninguém mais veria.
            logger.exception("erro inesperado no job", extra=_contexto_da_mensagem(mensagem))
            futuro.set_exception(erro)
        else:
            futuro.set_result(None)

    def _remover(self, futuro: Future[None]) -> None:
        with self._trava:
            self._em_andamento.pop(futuro, None)

    def _devolver(self, mensagem: Mensagem, contexto: dict[str, object]) -> None:
        """Mensagem que não vai ser processada agora: volta para a fila na hora."""
        try:
            self._fila.alterar_visibilidade(mensagem, 0)
        except Exception:
            logger.warning(
                "falha ao devolver a mensagem; ela volta quando a visibilidade expirar",
                extra=contexto,
                exc_info=True,
            )

    def _desligar(self) -> None:
        with self._trava:
            em_andamento = dict(self._em_andamento)
        if not em_andamento:
            return
        inicio = time.monotonic()
        decorrido = inicio - (self._momento_do_sinal or inicio)
        restante = max(0.0, self._opcoes.prazo_desligamento_s - decorrido)
        logger.info(
            "aguardando jobs em andamento",
            extra={"jobs": len(em_andamento), "prazo_restante_s": round(restante, 1)},
        )
        _, pendentes = wait(em_andamento, timeout=restante)
        if pendentes:
            logger.warning(
                "prazo de desligamento esgotado; cancelando jobs, as mensagens voltam à fila",
                extra={"jobs": len(pendentes)},
            )
            self._cancelar.set()
            _, presos = wait(pendentes, timeout=ESPERA_APOS_CANCELAR_S)
            if presos:
                # O job ignorou o cancelamento (ex.: chamada bloqueante). A mensagem volta
                # à fila agora; a thread é daemon e morre com o processo.
                self._abandonar.set()
                contextos = []
                for futuro in presos:
                    contexto = _contexto_da_mensagem(em_andamento[futuro])
                    self._devolver(em_andamento[futuro], contexto)
                    contextos.append(contexto)
                logger.error(
                    "jobs não terminaram após o cancelamento; mensagens devolvidas à fila, "
                    "encerrando sem esperar",
                    extra={"jobs": len(presos), "mensagens": contextos},
                )
        logger.info(
            "jobs finalizados no desligamento",
            extra={"duracao_s": round(time.monotonic() - inicio, 1)},
        )

    # ---- job ----

    def _executar_job(self, mensagem: Mensagem) -> None:
        contexto: dict[str, object] = {
            "message_id": mensagem.message_id,
            "tentativa": mensagem.tentativa,
        }
        try:
            solicitacao = SolicitacaoDeProcessamento.do_json(mensagem.corpo)
        except MensagemInvalida as erro:
            # Não apaga: depois das tentativas da redrive policy, a mensagem vai para a
            # DLQ, onde fica para análise.
            logger.error("mensagem fora do contrato", extra={**contexto, "erro": str(erro)})
            return
        contexto["video_id"] = solicitacao.video_id
        contexto["user_id"] = solicitacao.user_id
        contexto["event_id"] = solicitacao.event_id
        with correlacao(
            video_id=solicitacao.video_id,
            user_id=solicitacao.user_id,
            event_id=solicitacao.event_id,
        ):
            self._processar_job(solicitacao, mensagem, contexto)

    def _processar_job(
        self,
        solicitacao: SolicitacaoDeProcessamento,
        mensagem: Mensagem,
        contexto: dict[str, object],
    ) -> None:
        logger.info("job aceito", extra=contexto)
        self._publicar_iniciado(solicitacao, mensagem, contexto)

        inicio = time.monotonic()
        opcoes = self._opcoes
        try:
            with (
                Heartbeat(self._fila, mensagem, opcoes, contexto, self._abandonar),
                self._tarefa("processar_video", {"video_id": solicitacao.video_id}),
            ):
                self._processador.processar(solicitacao, self._cancelar, mensagem.tentativa)
        except Exception as erro:
            # Erro permanente já virou VideoFalhou dentro do processador; aqui só chegam
            # cancelamento e erro passageiro, e nos dois casos a mensagem volta à fila.
            tipo = classificar_erro(erro, mensagem.tentativa).tipo
            if tipo is TipoDeErro.CANCELADO:
                logger.warning(
                    "job cancelado no desligamento; a mensagem volta à fila", extra=contexto
                )
                # Volta na hora, e não só quando a visibilidade renovada pelo heartbeat expirar.
                self._devolver(mensagem, contexto)
            else:
                logger.exception(
                    "job falhou; a mensagem volta à fila", extra={**contexto, "tipo_erro": tipo}
                )
                if self._cancelar.is_set():
                    # Falhou já no desligamento: volta na hora, como um job cancelado.
                    self._devolver(mensagem, contexto)
            return

        try:
            self._fila.apagar(mensagem)
        except Exception:
            # O resultado já foi publicado: se a mensagem voltar, o replay é idempotente.
            logger.warning("falha ao apagar a mensagem", extra=contexto, exc_info=True)
        logger.info(
            "job concluído",
            extra={**contexto, "duracao_s": round(time.monotonic() - inicio, 1)},
        )

    def _publicar_iniciado(
        self,
        solicitacao: SolicitacaoDeProcessamento,
        mensagem: Mensagem,
        contexto: dict[str, object],
    ) -> None:
        if not self._opcoes.publicar_iniciado:
            return
        try:
            self._publicador.publicar(processamento_iniciado(solicitacao, mensagem.tentativa))
        except Exception:
            # Best effort (fiapx-video-api#22): CONCLUIDO e ERRO são aceitos a partir de NA_FILA.
            logger.warning(
                "falha ao publicar VideoProcessamentoIniciado", extra=contexto, exc_info=True
            )
