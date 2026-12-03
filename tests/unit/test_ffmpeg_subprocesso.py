"""Timeout, cancelamento e falha do subprocesso, com um Python no lugar do ffmpeg."""

import sys
import threading
import time
from pathlib import Path

import pytest

from video_worker.adapters.ffmpeg import ExtratorFfmpeg
from video_worker.application.portas import JobCancelado
from video_worker.domain.erros import TempoEsgotado, VideoInvalido

DORMIR = [sys.executable, "-c", "import time; time.sleep(30)"]


def test_timeout_encerra_o_processo_e_vira_tempo_esgotado() -> None:
    inicio = time.monotonic()

    with pytest.raises(TempoEsgotado):
        ExtratorFfmpeg(timeout_s=0.3)._executar(DORMIR, 0.3, threading.Event())

    assert time.monotonic() - inicio < 10


def test_cancelamento_encerra_o_processo_e_vira_job_cancelado() -> None:
    cancelar = threading.Event()
    threading.Timer(0.3, cancelar.set).start()
    inicio = time.monotonic()

    with pytest.raises(JobCancelado):
        ExtratorFfmpeg(timeout_s=60)._executar(DORMIR, 60, cancelar)

    assert time.monotonic() - inicio < 10


def test_codigo_de_saida_diferente_de_zero_vira_video_invalido_e_loga_o_stderr(
    caplog: pytest.LogCaptureFixture,
) -> None:
    comando = [
        sys.executable,
        "-c",
        "import sys; sys.stderr.write('moov atom not found'); sys.exit(1)",
    ]

    with pytest.raises(VideoInvalido, match="código 1"):
        ExtratorFfmpeg(timeout_s=10)._executar(comando, 10, threading.Event())

    assert any(getattr(r, "stderr", "") == "moov atom not found" for r in caplog.records)


def test_duracao_ilegivel_vira_video_invalido(tmp_path: Path) -> None:
    extrator = ExtratorFfmpeg(timeout_s=10)
    extrator._executar = lambda *_: "N/A"  # type: ignore[method-assign]

    with pytest.raises(VideoInvalido, match="não informou a duração"):
        extrator.duracao_s(tmp_path / "video", threading.Event())


def test_duracao_zero_vira_video_invalido(tmp_path: Path) -> None:
    extrator = ExtratorFfmpeg(timeout_s=10)
    extrator._executar = lambda *_: "0.000\n"  # type: ignore[method-assign]

    with pytest.raises(VideoInvalido, match="duração inválida"):
        extrator.duracao_s(tmp_path / "video", threading.Event())
