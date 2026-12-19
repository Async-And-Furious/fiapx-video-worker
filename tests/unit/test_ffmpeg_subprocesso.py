"""Timeout, cancelamento e falha do subprocesso, com um Python no lugar do ffmpeg."""

import sys
import threading
import time
from pathlib import Path

import pytest

from video_worker.adapters.ffmpeg import ExtratorFfmpeg, ProcessoInterrompido, SemEspacoEmDisco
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


@pytest.mark.parametrize("saida", ["N/A\n", ""])
def test_duracao_ausente_no_container_e_desconhecida(
    tmp_path: Path, saida: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    extrator = ExtratorFfmpeg(timeout_s=10)
    monkeypatch.setattr(extrator, "_executar", lambda *_: saida)

    assert extrator.duracao_s(tmp_path / "video", threading.Event()) is None


def test_duracao_ilegivel_vira_video_invalido(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    extrator = ExtratorFfmpeg(timeout_s=10)
    monkeypatch.setattr(extrator, "_executar", lambda *_: "abc")

    with pytest.raises(VideoInvalido, match="não informou a duração"):
        extrator.duracao_s(tmp_path / "video", threading.Event())


def test_resolucao_e_a_da_maior_faixa(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    extrator = ExtratorFfmpeg(timeout_s=10)
    saida = '{"streams": [{"width": 640, "height": 360}, {"width": 3840, "height": 2160}]}'
    monkeypatch.setattr(extrator, "_executar", lambda *_: saida)

    assert extrator.resolucao(tmp_path / "video", threading.Event()) == (3840, 2160)


@pytest.mark.parametrize("saida", ['{"streams": []}', '{"streams": [{}]}'])
def test_sem_resolucao_vira_video_invalido(
    tmp_path: Path, saida: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    extrator = ExtratorFfmpeg(timeout_s=10)
    monkeypatch.setattr(extrator, "_executar", lambda *_: saida)

    with pytest.raises(VideoInvalido, match="não informou a resolução"):
        extrator.resolucao(tmp_path / "video", threading.Event())


@pytest.mark.parametrize("saida", ["", "isto não é JSON", '{"streams": [', "{}", "[]", "null"])
def test_saida_ilegivel_do_ffprobe_vira_video_invalido(
    tmp_path: Path, saida: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    extrator = ExtratorFfmpeg(timeout_s=10)
    monkeypatch.setattr(extrator, "_executar", lambda *_: saida)

    with pytest.raises(VideoInvalido, match="saída ilegível"):
        extrator.resolucao(tmp_path / "video", threading.Event())


@pytest.mark.skipif(sys.platform == "win32", reason="morte por sinal só em POSIX")
def test_processo_morto_por_sinal_e_passageiro_e_nao_video_invalido() -> None:
    comando = [sys.executable, "-c", "import os, signal; os.kill(os.getpid(), signal.SIGKILL)"]

    with pytest.raises(ProcessoInterrompido, match="sinal 9"):
        ExtratorFfmpeg(timeout_s=10)._executar(comando, 10, threading.Event())


def test_disco_cheio_e_passageiro_e_nao_video_invalido() -> None:
    comando = [
        sys.executable,
        "-c",
        "import sys; sys.stderr.write('frame_0042.png: No space left on device'); sys.exit(1)",
    ]

    with pytest.raises(SemEspacoEmDisco):
        ExtratorFfmpeg(timeout_s=10)._executar(comando, 10, threading.Event())


def test_extracao_passa_o_limite_de_tempo_ao_ffmpeg(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    comandos: list[list[str]] = []

    def registrar(comando: list[str], *_: object) -> str:
        comandos.append(comando)
        return ""

    extrator = ExtratorFfmpeg(timeout_s=10)
    monkeypatch.setattr(extrator, "_executar", registrar)

    extrator.extrair(tmp_path / "video", tmp_path, threading.Event(), limite_s=902)

    assert comandos[0][comandos[0].index("-t") + 1] == "902"


@pytest.mark.parametrize("saida", ["0.000\n", "nan\n", "inf\n"])
def test_duracao_zero_ou_nao_finita_vira_video_invalido(
    tmp_path: Path, saida: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    extrator = ExtratorFfmpeg(timeout_s=10)
    monkeypatch.setattr(extrator, "_executar", lambda *_: saida)

    with pytest.raises(VideoInvalido, match="duração inválida"):
        extrator.duracao_s(tmp_path / "video", threading.Event())
