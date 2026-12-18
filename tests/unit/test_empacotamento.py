import zipfile
from pathlib import Path

from video_worker.application.empacotamento import empacotar_frames


def test_grava_sem_compressao_e_apaga_cada_frame(tmp_path: Path) -> None:
    frames = []
    for i in range(1, 4):
        frame = tmp_path / f"frame_{i:04d}.png"
        frame.write_bytes(b"png" * i)
        frames.append(frame)
    destino = tmp_path / "frames.zip"

    quantidade = empacotar_frames(frames, destino)

    assert quantidade == 3
    assert not any(frame.exists() for frame in frames)
    with zipfile.ZipFile(destino) as arquivo_zip:
        assert arquivo_zip.namelist() == ["frame_0001.png", "frame_0002.png", "frame_0003.png"]
        assert all(i.compress_type == zipfile.ZIP_STORED for i in arquivo_zip.infolist())
        assert arquivo_zip.read("frame_0002.png") == b"pngpng"
