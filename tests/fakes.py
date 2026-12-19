"""Dublês das portas, com a semântica de visibilidade do SQS."""

import io
import itertools
import logging
import threading
import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import override

from video_worker.application.portas import JobCancelado, Mensagem
from video_worker.domain.eventos import Envelope, SolicitacaoDeProcessamento


class ColetorDeLogs(logging.Handler):
    """Guarda os LogRecords, com os atributos do record; a saída JSON fica no StringIO."""

    def __init__(self) -> None:
        super().__init__()
        self.registros: list[logging.LogRecord] = []

    @override
    def emit(self, record: logging.LogRecord) -> None:
        self.registros.append(record)


@dataclass(frozen=True)
class SaidaDeLogs:
    """Saída JSON de ``configurar_logs`` (``texto``) e os records vistos (``registros``)."""

    texto: io.StringIO
    registros: ColetorDeLogs


@dataclass
class _Registro:
    message_id: str
    corpo: str
    visivel_em: float = 0.0
    recebimentos: int = 0
    receipt_atual: str = ""
    apagada: bool = False


class FilaEmMemoria:
    """Fila com visibility timeout: uma mensagem recebida some até a visibilidade expirar."""

    def __init__(
        self,
        visibilidade_padrao_s: float = 30.0,
        dlq: FilaEmMemoria | None = None,
        max_recebimentos: int = 5,
    ) -> None:
        self.visibilidade_padrao_s = visibilidade_padrao_s
        self.dlq = dlq
        self.max_recebimentos = max_recebimentos
        self._registros: dict[str, _Registro] = {}
        self._receipts: dict[str, str] = {}
        self._ids = itertools.count(1)
        self._trava = threading.Lock()
        self.pedidos_de_recebimento: list[int] = []

    def enviar(self, corpo: str) -> str:
        with self._trava:
            message_id = f"m-{next(self._ids)}"
            self._registros[message_id] = _Registro(message_id, corpo)
            return message_id

    def receber(self, maximo: int, espera_s: int) -> list[Mensagem]:
        self.pedidos_de_recebimento.append(maximo)
        limite = time.monotonic() + min(espera_s, 0.05)
        while True:
            with self._trava:
                agora = time.monotonic()
                visiveis = [
                    r for r in self._registros.values() if not r.apagada and r.visivel_em <= agora
                ][:maximo]
                mensagens = []
                for registro in visiveis:
                    if self.dlq is not None and registro.recebimentos >= self.max_recebimentos:
                        # Redrive policy: passou do maxReceiveCount, vai para a DLQ.
                        registro.apagada = True
                        self.dlq.enviar(registro.corpo)
                        continue
                    registro.recebimentos += 1
                    registro.visivel_em = agora + self.visibilidade_padrao_s
                    registro.receipt_atual = f"{registro.message_id}#{registro.recebimentos}"
                    self._receipts[registro.receipt_atual] = registro.message_id
                    mensagens.append(
                        Mensagem(
                            registro.message_id,
                            registro.receipt_atual,
                            registro.corpo,
                            registro.recebimentos,
                        )
                    )
            if mensagens or time.monotonic() >= limite:
                return mensagens
            time.sleep(0.005)

    def _registro(self, mensagem: Mensagem) -> _Registro:
        registro = self._registros[self._receipts[mensagem.receipt_handle]]
        if registro.receipt_atual != mensagem.receipt_handle:
            raise RuntimeError("ReceiptHandle expirado")
        return registro

    def apagar(self, mensagem: Mensagem) -> None:
        with self._trava:
            self._registro(mensagem).apagada = True

    def alterar_visibilidade(self, mensagem: Mensagem, segundos: int) -> None:
        with self._trava:
            self._registro(mensagem).visivel_em = time.monotonic() + segundos

    # ---- inspeção ----
    def pendentes(self) -> int:
        return sum(1 for r in self._registros.values() if not r.apagada)

    def apagada(self, message_id: str) -> bool:
        return self._registros[message_id].apagada

    def recebimentos(self, message_id: str) -> int:
        return self._registros[message_id].recebimentos

    def visivel(self, message_id: str) -> bool:
        registro = self._registros[message_id]
        return not registro.apagada and registro.visivel_em <= time.monotonic()


@dataclass
class PublicadorEmMemoria:
    eventos: list[Envelope] = field(default_factory=list)
    falhar: bool = False

    def publicar(self, evento: Envelope) -> None:
        if self.falhar:
            raise ConnectionError("SQS fora")
        self.eventos.append(evento)


class ProcessadorLento:
    """Simula um job: dura ``duracao_s`` (ou até ser cancelado) e mede a concorrência."""

    def __init__(self, duracao_s: float = 0.1, falhar: bool = False) -> None:
        self.duracao_s = duracao_s
        self.falhar = falhar
        self.simultaneos = 0
        self.maximo_simultaneos = 0
        self.processados: list[str] = []
        self.iniciados = threading.Event()
        self._trava = threading.Lock()

    def processar(
        self,
        solicitacao: SolicitacaoDeProcessamento,
        cancelar: threading.Event,
        tentativa: int = 1,
    ) -> None:
        with self._trava:
            self.simultaneos += 1
            self.maximo_simultaneos = max(self.maximo_simultaneos, self.simultaneos)
        self.iniciados.set()
        try:
            if cancelar.wait(self.duracao_s):
                raise JobCancelado(solicitacao.video_id)
            if self.falhar:
                raise RuntimeError("falha simulada")
            with self._trava:
                self.processados.append(solicitacao.video_id)
        finally:
            with self._trava:
                self.simultaneos -= 1


class ArmazenamentoEmMemoria:
    def __init__(self, objetos: dict[str, bytes] | None = None) -> None:
        self.objetos: dict[str, bytes] = dict(objetos or {})
        self.metadados_gravados: dict[str, dict[str, str]] = {}
        self.downloads = 0
        self.falhar_download: Exception | None = None
        self.falhar_ao_enviar = False

    def baixar(self, chave: str, destino: Path, cancelar: threading.Event) -> None:
        if cancelar.is_set():
            raise JobCancelado("download interrompido no desligamento")
        self.downloads += 1
        if self.falhar_download:
            raise self.falhar_download
        destino.write_bytes(self.objetos[chave])

    def enviar(self, origem: Path, chave: str, metadados: Mapping[str, str]) -> None:
        if self.falhar_ao_enviar:
            raise ConnectionError("S3 fora")
        self.objetos[chave] = origem.read_bytes()
        self.metadados_gravados[chave] = dict(metadados)

    def metadados(self, chave: str) -> Mapping[str, str] | None:
        if chave not in self.objetos:
            return None
        return self.metadados_gravados.get(chave, {})


class ExtratorFalso:
    def __init__(
        self, duracao_s: float | None = 10.0, frames: int = 10, erro: Exception | None = None
    ) -> None:
        self.duracao = duracao_s
        self.frames = frames
        self.erro = erro
        self.dimensoes = (1280, 720)
        self.extraiu = False
        self.extracoes = 0
        self.videos_recebidos: list[Path] = []
        self.limites: list[int | None] = []

    def duracao_s(self, video: Path, cancelar: threading.Event) -> float | None:
        self.videos_recebidos.append(video)
        return self.duracao

    def resolucao(self, video: Path, cancelar: threading.Event) -> tuple[int, int]:
        return self.dimensoes

    def extrair(
        self, video: Path, pasta: Path, cancelar: threading.Event, limite_s: int | None = None
    ) -> list[Path]:
        self.extraiu = True
        self.extracoes += 1
        self.limites.append(limite_s)
        if self.erro:
            raise self.erro
        caminhos = []
        for i in range(1, self.frames + 1):
            caminho = pasta / f"frame_{i:04d}.png"
            caminho.write_bytes(b"\x89PNG" + bytes([i % 256]))
            caminhos.append(caminho)
        return caminhos


class MetricasEmMemoria:
    """Guarda os eventos de negócio (#28) em vez de enviá-los à New Relic."""

    def __init__(self) -> None:
        self.processados: list[dict[str, object]] = []
        self.falhas: list[dict[str, object]] = []

    def video_processado(
        self, video_id: str, duracao_ms: int, qtd_frames: int, bytes_zip: int
    ) -> None:
        self.processados.append(
            {
                "video_id": video_id,
                "duracao_ms": duracao_ms,
                "qtd_frames": qtd_frames,
                "bytes_zip": bytes_zip,
            }
        )

    def video_falhou(self, video_id: str, codigo: str) -> None:
        self.falhas.append({"video_id": video_id, "codigo": codigo})
