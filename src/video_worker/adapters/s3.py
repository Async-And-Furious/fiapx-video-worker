"""Adaptador do Amazon S3. ``download_file``/``upload_file`` fazem streaming (multipart)."""

import threading
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING

from video_worker.application.portas import JobCancelado

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client


class ArmazenamentoS3:
    def __init__(self, cliente: S3Client, bucket: str) -> None:
        self._cliente = cliente
        self._bucket = bucket

    def baixar(self, chave: str, destino: Path, cancelar: threading.Event) -> None:
        # O boto3 chama o callback a cada trecho recebido; a exceção aborta a transferência.
        # Sem isso, um SIGTERM no meio do download de um vídeo grande só pararia no SIGKILL.
        def _observar_cancelamento(_bytes: int) -> None:
            if cancelar.is_set():
                raise JobCancelado("download interrompido no desligamento")

        if cancelar.is_set():
            raise JobCancelado("download interrompido no desligamento")
        self._cliente.download_file(
            self._bucket, chave, str(destino), Callback=_observar_cancelamento
        )

    def enviar(self, origem: Path, chave: str, metadados: Mapping[str, str]) -> None:
        self._cliente.upload_file(
            str(origem),
            self._bucket,
            chave,
            ExtraArgs={"ContentType": "application/zip", "Metadata": dict(metadados)},
        )
