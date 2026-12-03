"""Adaptador do ffmpeg/ffprobe.

Sempre lista de argumentos, nunca ``shell=True``. Em vez de ``subprocess.run`` o
ffmpeg roda com ``Popen`` e espera em fatias, com as mesmas garantias (código de
saída conferido e timeout) e mais uma: no desligamento do pod o processo é encerrado
com ``terminate()`` (fiapx-video-api#22).
"""

import logging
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

    def duracao_s(self, video: Path, cancelar: threading.Event) -> float:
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
        try:
            duracao = float(saida.strip())
        except ValueError as erro:
            raise VideoInvalido(f"ffprobe não informou a duração: {saida.strip()!r}") from erro
        if duracao <= 0:
            raise VideoInvalido(f"duração inválida: {duracao}")
        return duracao

    def extrair(self, video: Path, pasta: Path, cancelar: threading.Event) -> list[Path]:
        self._executar(
            [
                self._ffmpeg,
                "-nostdin",
                "-hide_banner",
                "-loglevel",
                "error",
                "-i",
                str(video),
                "-vf",
                f"fps={FRAMES_POR_SEGUNDO}",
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
