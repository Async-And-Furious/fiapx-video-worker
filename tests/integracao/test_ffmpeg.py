import shutil
import subprocess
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


@pytest.mark.parametrize("tamanho", ["1920x1080", "1080x1920", "3840x2160"])
def test_le_a_resolucao_do_video(tmp_path: Path, tamanho: str) -> None:
    video = tmp_path / "video.mp4"
    origem = f"color=size={tamanho}:duration=1:rate=1"
    subprocess.run(
        ["ffmpeg", "-nostdin", "-loglevel", "error", "-f", "lavfi", "-i", origem, str(video)],
        check=True,
        timeout=60,
    )

    largura, altura = ExtratorFfmpeg(timeout_s=60).resolucao(video, threading.Event())

    assert f"{largura}x{altura}" == tamanho


def test_audio_sem_video_e_invalido(tmp_path: Path) -> None:
    audio = tmp_path / "video.mp4"
    origem = "sine=duration=1"
    subprocess.run(
        ["ffmpeg", "-nostdin", "-loglevel", "error", "-f", "lavfi", "-i", origem, str(audio)],
        check=True,
        timeout=60,
    )

    with pytest.raises(VideoInvalido, match="resolução"):
        ExtratorFfmpeg(timeout_s=60).resolucao(audio, threading.Event())


def test_video_de_10_s_gera_10_frames_png(tmp_path: Path) -> None:
    frames = ExtratorFfmpeg(timeout_s=60).extrair(VIDEO_10S, tmp_path, threading.Event())

    assert [f.name for f in frames] == [f"frame_{i:04d}.png" for i in range(1, 11)]
    assert all(f.read_bytes().startswith(b"\x89PNG") for f in frames)


def test_video_de_10_bits_gera_png_de_8_bits_por_cor(tmp_path: Path) -> None:
    video = tmp_path / "video.mkv"
    gerar = ["ffmpeg", "-nostdin", "-loglevel", "error", "-f", "lavfi"]
    origem = "testsrc=duration=1:size=160x120:rate=1"
    subprocess.run(
        [*gerar, "-i", origem, "-c:v", "ffv1", "-pix_fmt", "yuv420p10le", str(video)],
        check=True,
        timeout=60,
    )

    [frame] = ExtratorFfmpeg(timeout_s=60).extrair(video, tmp_path, threading.Event())

    # Cabeçalho do PNG (IHDR): byte 24 é a profundidade por canal; byte 25, o tipo (2 = RGB).
    assert tuple(frame.read_bytes()[24:26]) == (8, 2)


def test_arquivo_corrompido_com_extensao_aceita_e_video_invalido(tmp_path: Path) -> None:
    corrompido = tmp_path / "video.mp4"
    corrompido.write_bytes(b"isto nao e um video" * 100)
    extrator = ExtratorFfmpeg(timeout_s=60)

    with pytest.raises(VideoInvalido):
        extrator.duracao_s(corrompido, threading.Event())
    with pytest.raises(VideoInvalido):
        extrator.extrair(corrompido, tmp_path, threading.Event())


def test_webm_sem_duracao_no_cabecalho_ainda_gera_os_frames(tmp_path: Path) -> None:
    """WebM gravado em fluxo (como o MediaRecorder do navegador) não tem duração no container."""
    webm = tmp_path / "gravado.webm"
    with webm.open("wb") as saida:
        subprocess.run(
            [
                "ffmpeg",
                "-nostdin",
                "-loglevel",
                "error",
                "-f",
                "lavfi",
                "-i",
                "testsrc=duration=5:size=160x120:rate=10",
                "-c:v",
                "libvpx",
                "-f",
                "webm",
                "pipe:1",
            ],
            stdout=saida,
            check=True,
            timeout=60,
        )
    extrator = ExtratorFfmpeg(timeout_s=60)
    pasta = tmp_path / "frames"
    pasta.mkdir()

    assert extrator.duracao_s(webm, threading.Event()) is None
    assert len(extrator.extrair(webm, pasta, threading.Event(), limite_s=900)) == 5
