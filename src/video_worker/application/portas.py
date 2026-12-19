"""Portas da aplicação. Os adaptadores (SQS, S3, ffmpeg) as implementam."""

import threading
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from video_worker.domain.erros import Cancelamento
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


class MetricasDeProcessamento(Protocol):
    """Eventos de negócio para o dashboard (#28). Sem dado pessoal: só ids e números."""

    def video_processado(
        self, video_id: str, duracao_ms: int, qtd_frames: int, bytes_zip: int
    ) -> None: ...

    def video_falhou(self, video_id: str, codigo: str) -> None: ...


class SemMetricas:
    """Não registra nada: testes e execução sem New Relic."""

    def video_processado(
        self, video_id: str, duracao_ms: int, qtd_frames: int, bytes_zip: int
    ) -> None:
        pass

    def video_falhou(self, video_id: str, codigo: str) -> None:
        pass


class ProcessadorDeVideo(Protocol):
    """Processa um job até publicar o resultado.

    Retornar normalmente significa que o resultado foi publicado e a mensagem pode
    ser apagada. Qualquer exceção deixa a mensagem na fila. ``cancelar`` é marcado no
    desligamento: o processador deve interromper o trabalho (inclusive o ffmpeg).
    """

    def processar(
        self,
        solicitacao: SolicitacaoDeProcessamento,
        cancelar: threading.Event,
        tentativa: int,
    ) -> None: ...


class ArmazenamentoDeArquivos(Protocol):
    """Bucket de vídeos e zips. Download e upload em streaming, direto do/para o disco."""

    def baixar(self, chave: str, destino: Path, cancelar: threading.Event) -> None:
        """Interrompe o download com ``JobCancelado`` quando ``cancelar`` é marcado."""
        ...

    def enviar(self, origem: Path, chave: str, metadados: Mapping[str, str]) -> None: ...

    def metadados(self, chave: str) -> Mapping[str, str] | None:
        """Metadados do objeto, ou ``None`` se ele não existe."""
        ...


class ExtratorDeFrames(Protocol):
    def duracao_s(self, video: Path, cancelar: threading.Event) -> float | None:
        """Duração em segundos, ou ``None`` se o arquivo não a informa."""
        ...

    def resolucao(self, video: Path, cancelar: threading.Event) -> tuple[int, int]:
        """Largura e altura do vídeo, em pixels."""
        ...

    def extrair(
        self, video: Path, pasta: Path, cancelar: threading.Event, limite_s: int | None = None
    ) -> list[Path]:
        """Extrai 1 frame por segundo em ``pasta``, até ``limite_s``, e devolve os arquivos."""
        ...


class JobCancelado(Cancelamento):
    """O job foi interrompido pelo desligamento do pod; a mensagem volta à fila."""
