"""Portas da aplicação. Os adaptadores (SQS, S3, ffmpeg) as implementam."""

import threading
from dataclasses import dataclass
from typing import Protocol

from video_worker.domain.eventos import Envelope, SolicitacaoDeProcessamento

LIMITE_SQS_POR_RECEBIMENTO = 10
"""Máximo de mensagens que o ``ReceiveMessage`` do SQS devolve numa chamada."""


@dataclass(frozen=True, slots=True)
class Mensagem:
    """Uma mensagem recebida da fila, com o que é preciso para apagá-la ou estendê-la."""

    message_id: str
    receipt_handle: str
    corpo: str
    tentativa: int = 1  # ApproximateReceiveCount


class Fila(Protocol):
    def receber(self, maximo: int, espera_s: int) -> list[Mensagem]: ...

    def apagar(self, mensagem: Mensagem) -> None: ...

    def alterar_visibilidade(self, mensagem: Mensagem, segundos: int) -> None: ...


class PublicadorDeEventos(Protocol):
    def publicar(self, evento: Envelope) -> None: ...


class ProcessadorDeVideo(Protocol):
    """Processa um job até publicar o resultado.

    Retornar normalmente significa que o resultado foi publicado e a mensagem pode
    ser apagada. Qualquer exceção deixa a mensagem na fila. ``cancelar`` é marcado no
    desligamento: o processador deve interromper o trabalho (inclusive o ffmpeg).
    """

    def processar(
        self, solicitacao: SolicitacaoDeProcessamento, cancelar: threading.Event
    ) -> None: ...


class JobCancelado(Exception):
    """O job foi interrompido pelo desligamento do pod; a mensagem volta à fila."""
