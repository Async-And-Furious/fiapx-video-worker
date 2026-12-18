"""Adaptador do ffmpeg/ffprobe.

Sempre lista de argumentos, nunca ``shell=True``. Em vez de ``subprocess.run`` o
ffmpeg roda com ``Popen`` e espera em fatias, com as mesmas garantias (código de
saída conferido e timeout) e mais uma: no desligamento do pod o processo é encerrado
com ``terminate()`` (fiapx-video-api#22).
"""

import json
import logging
import math
import subprocess
import tempfile
import threading
import time
from pathlib import Path

from video_worker.application.portas import JobCancelado
from video_worker.domain.erros import TempoEsgotado, VideoInvalido
from video_worker.domain.video import FRAMES_POR_SEGUNDO, PADRAO_FRAME

logger = logging.getLogger(__name__)

FATIA_DE_ESPERA_S = 0.2
ESPERA_APOS_TERMINATE_S = 5.0
LIMITE_STDERR = 2000


class ProcessoInterrompido(RuntimeError):
    """O ffmpeg/ffprobe morreu por sinal (ex.: OOM killer). Não é culpa do vídeo: passageiro."""


class SemEspacoEmDisco(RuntimeError):
    """O ffmpeg falhou por falta de disco. Não é culpa do vídeo: passageiro."""


# Mensagens de disco cheio no stderr do ffmpeg (ENOSPC, e a do Windows nos testes locais).
_DISCO_CHEIO = ("No space left on device", "There is not enough space on the disk")


class ExtratorFfmpeg:
    def __init__(
        self,
        timeout_s: float,
        timeout_ffprobe_s: float = 30.0,
        ffmpeg: str = "ffmpeg",
        ffprobe: str = "ffprobe",
    ) -> None:
        self._timeout_s = timeout_s
        self._timeout_ffprobe_s = timeout_ffprobe_s
        self._ffmpeg = ffmpeg
        self._ffprobe = ffprobe

    def duracao_s(self, video: Path, cancelar: threading.Event) -> float | None:
        """Duração do vídeo, ou ``None`` se o container não a informa.

        WebM gravado pelo navegador (MediaRecorder) e alguns MKV não têm duração no
        cabeçalho: o ffprobe imprime ``N/A``, mas o ffmpeg extrai os frames normalmente.
        """
        saida = self._executar(
            [
                self._ffprobe,
                "-v",
                "error",
                "-show_entries",
                "format=duration",
                "-of",
                "default=noprint_wrappers=1:nokey=1",
                str(video),
            ],
            self._timeout_ffprobe_s,
            cancelar,
        )
        texto = saida.strip()
        if texto in {"", "N/A"}:
            return None
        try:
            duracao = float(texto)
        except ValueError as erro:
            raise VideoInvalido(f"ffprobe não informou a duração: {texto!r}") from erro
        # nan passaria pelas duas comparações (nan <= 0 e nan > máximo são falsas).
        if not math.isfinite(duracao) or duracao <= 0:
            raise VideoInvalido(f"duração inválida: {duracao}")
        return duracao

    def resolucao(self, video: Path, cancelar: threading.Event) -> tuple[int, int]:
        """Resolução da maior faixa de vídeo, que é a que o ffmpeg escolhe para extrair."""
        saida = self._executar(
            [
                self._ffprobe,
                "-v",
                "error",
                "-select_streams",
                "V",  # maiúsculo: ignora imagem de capa, que o ffmpeg também não extrai
                "-show_entries",
                "stream=width,height",
                "-of",
                "json",
                str(video),
            ],
            self._timeout_ffprobe_s,
            cancelar,
        )
        try:
            streams = json.loads(saida)["streams"]
        except (ValueError, KeyError, TypeError) as erro:
            # Sem isto, o erro seria passageiro e o job só terminaria na DLQ.
            raise VideoInvalido(f"ffprobe devolveu saída ilegível: {saida[:200]!r}") from erro
        faixas = [(f.get("width", 0), f.get("height", 0)) for f in streams]
        largura, altura = max(faixas, key=lambda f: f[0] * f[1], default=(0, 0))
        if largura <= 0 or altura <= 0:
            raise VideoInvalido("ffprobe não informou a resolução do vídeo")
        return largura, altura

    def extrair(
        self, video: Path, pasta: Path, cancelar: threading.Event, limite_s: int | None = None
    ) -> list[Path]:
        # -t: nunca lê além do limite, mesmo quando a duração era desconhecida (N/A).
        limite = [] if limite_s is None else ["-t", str(limite_s)]
        self._executar(
            [
                self._ffmpeg,
                "-nostdin",
                "-hide_banner",
                "-loglevel",
                "error",
                "-i",
                str(video),
                *limite,
                "-vf",
                f"fps={FRAMES_POR_SEGUNDO}",
                # Vídeo de 10 bits (HDR) geraria PNG de 48 bits, fora da conta de disco do pod.
                "-pix_fmt",
                "rgb24",
                "-y",
                str(pasta / PADRAO_FRAME),
            ],
            self._timeout_s,
            cancelar,
        )
        return sorted(pasta.glob("frame_*.png"))

    def _executar(self, comando: list[str], timeout_s: float, cancelar: threading.Event) -> str:
        programa = Path(comando[0]).name
        # stderr em arquivo, não em pipe: um pipe cheio travaria o ffmpeg enquanto esperamos.
        with (
            tempfile.TemporaryFile() as stdout,
            tempfile.TemporaryFile() as stderr,
        ):
            processo = subprocess.Popen(  # noqa: S603 - lista de argumentos, sem shell
                comando, stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr
            )
            limite = time.monotonic() + timeout_s
            while True:
                try:
                    processo.wait(timeout=FATIA_DE_ESPERA_S)
                    break
                except subprocess.TimeoutExpired:
                    if cancelar.is_set():
                        self._encerrar(processo)
                        raise JobCancelado(f"{programa} encerrado no desligamento") from None
                    if time.monotonic() >= limite:
                        self._encerrar(processo)
                        raise TempoEsgotado(f"{programa} passou de {timeout_s:.0f} s") from None
            stderr.seek(0)
            erro = stderr.read().decode("utf-8", "replace")[-LIMITE_STDERR:]
            if processo.returncode < 0:
                # Morte por sinal (SIGKILL do OOM killer, por exemplo): tentar de novo pode dar
                # certo em outro momento ou em outro pod.
                logger.warning(
                    "%s morto por sinal",
                    programa,
                    extra={"codigo_saida": processo.returncode, "stderr": erro},
                )
                raise ProcessoInterrompido(f"{programa} morto pelo sinal {-processo.returncode}")
            if processo.returncode != 0 and any(m in erro for m in _DISCO_CHEIO):
                # Um vídeo válido não pode virar VideoInvalido (permanente) por disco cheio.
                logger.warning(
                    "%s sem espaço em disco",
                    programa,
                    extra={"codigo_saida": processo.returncode, "stderr": erro},
                )
                raise SemEspacoEmDisco(f"{programa} sem espaço em disco")
            if processo.returncode != 0:
                # O stderr só vai para o log; o motivo enviado ao usuário é genérico (#24).
                logger.warning(
                    "%s falhou",
                    programa,
                    extra={"codigo_saida": processo.returncode, "stderr": erro},
                )
                raise VideoInvalido(f"{programa} terminou com código {processo.returncode}")
            stdout.seek(0)
            return stdout.read().decode("utf-8", "replace")

    @staticmethod
    def _encerrar(processo: subprocess.Popen[bytes]) -> None:
        processo.terminate()
        try:
            processo.wait(timeout=ESPERA_APOS_TERMINATE_S)
        except subprocess.TimeoutExpired:
            processo.kill()
            processo.wait()
