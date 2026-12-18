"""Geração do zip com os frames."""

import zipfile
from collections.abc import Sequence
from pathlib import Path


def empacotar_frames(frames: Sequence[Path], destino: Path) -> int:
    """Grava os frames em ``destino`` e apaga cada PNG assim que entra no zip.

    ``ZIP_STORED``: PNG já é comprimido, deflate só gastaria CPU. Apagar cada frame
    logo após gravá-lo mantém o pico de disco perto de uma cópia dos frames, não duas.
    """
    with zipfile.ZipFile(destino, "w", compression=zipfile.ZIP_STORED) as arquivo_zip:
        for frame in frames:
            arquivo_zip.write(frame, arcname=frame.name)
            frame.unlink()
    return len(frames)
