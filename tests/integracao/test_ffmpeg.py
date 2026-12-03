import shutil
import threading
from pathlib import Path

import pytest

from video_worker.adapters.ffmpeg import ExtratorFfmpeg
from video_worker.domain.erros import VideoInvalido

pytestmark = [
    pytest.mark.integracao,
    pytest.mark.skipif(shutil.which("ffmpeg") is None, reason="ffmpeg não instalado"),
]

VIDEO_10S = Path(__file__).parent.parent / "fixtures" / "video-10s.mp4"


def test_le_a_duracao_do_video() -> None:
    assert ExtratorFfmpeg(timeout_s=60).duracao_s(VIDEO_10S, threading.Event()) == pytest.approx(
        10.0, abs=0.1
    )


def test_video_de_10_s_gera_10_frames_png(tmp_path: Path) -> None:
    frames = ExtratorFfmpeg(timeout_s=60).extrair(VIDEO_10S, tmp_path, threading.Event())

    assert [f.name for f in frames] == [f"frame_{i:04d}.png" for i in range(1, 11)]
    assert all(f.read_bytes().startswith(b"\x89PNG") for f in frames)


def test_arquivo_corrompido_com_extensao_aceita_e_video_invalido(tmp_path: Path) -> None:
    corrompido = tmp_path / "video.mp4"
    corrompido.write_bytes(b"isto nao e um video" * 100)
    extrator = ExtratorFfmpeg(timeout_s=60)

    with pytest.raises(VideoInvalido):
        extrator.duracao_s(corrompido, threading.Event())
    with pytest.raises(VideoInvalido):
        extrator.extrair(corrompido, tmp_path, threading.Event())
