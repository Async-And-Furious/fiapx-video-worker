"""Adaptador do Amazon S3. ``download_file``/``upload_file`` fazem streaming (multipart)."""

from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client


class ArmazenamentoS3:
    def __init__(self, cliente: S3Client, bucket: str) -> None:
        self._cliente = cliente
        self._bucket = bucket

    def baixar(self, chave: str, destino: Path) -> None:
        self._cliente.download_file(self._bucket, chave, str(destino))

    def enviar(self, origem: Path, chave: str, metadados: Mapping[str, str]) -> None:
        self._cliente.upload_file(
            str(origem),
            self._bucket,
            chave,
            ExtraArgs={"ContentType": "application/zip", "Metadata": dict(metadados)},
        )
