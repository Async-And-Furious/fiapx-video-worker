"""Idempotência pelo ``videoId`` (ADR-0003 §7): o zip no S3 é a prova de que o job terminou."""

import logging

from video_worker.application.portas import ArmazenamentoDeArquivos

logger = logging.getLogger(__name__)

METADADO_FRAMES = "frames"  # vira x-amz-meta-frames no S3


def frames_do_zip_existente(armazenamento: ArmazenamentoDeArquivos, chave_zip: str) -> int | None:
    """Frames do zip já gravado, ou ``None`` se ele não existe (ou está incompleto)."""
    metadados = armazenamento.metadados(chave_zip)
    if metadados is None:
        return None
    try:
        frames = int(metadados.get(METADADO_FRAMES, ""))
    except ValueError:
        frames = 0
    if frames <= 0:
        logger.warning(
            "zip existente sem x-amz-meta-frames; reprocessando", extra={"chave_zip": chave_zip}
        )
        return None
    return frames
