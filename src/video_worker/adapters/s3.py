"""Adaptador do Amazon S3. ``download_file``/``upload_file`` fazem streaming (multipart)."""

from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING

from botocore.exceptions import ClientError

from video_worker.domain.erros import ArquivoAusente

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

# download_file faz um HeadObject antes, e a resposta de um HEAD não tem corpo: só o
# código HTTP. Com s3:ListBucket na role (#12), objeto ausente é sempre "404".
# "403" fica de fora de propósito: no HEAD ele não distingue "sem permissão no objeto" de
# credencial expirada, relógio fora ou policy aplicada errada, que passam sozinhos. Se for
# permanente de verdade, o maxReceiveCount leva a mensagem à DLQ (TENTATIVAS_ESGOTADAS).
_AUSENTE = frozenset({"404", "NoSuchKey", "NotFound"})


def _codigo(erro: ClientError) -> str:
    return str(erro.response.get("Error", {}).get("Code", ""))


class ArmazenamentoS3:
    def __init__(self, cliente: S3Client, bucket: str) -> None:
        self._cliente = cliente
        self._bucket = bucket

    def baixar(self, chave: str, destino: Path) -> None:
        try:
            self._cliente.download_file(self._bucket, chave, str(destino))
        except ClientError as erro:
            if _codigo(erro) in _AUSENTE:
                # Erro permanente (fiapx-video-api#24): o arquivo não vai aparecer sozinho.
                raise ArquivoAusente(f"{_codigo(erro)} ao baixar {chave}") from erro
            raise

    def enviar(self, origem: Path, chave: str, metadados: Mapping[str, str]) -> None:
        self._cliente.upload_file(
            str(origem),
            self._bucket,
            chave,
            ExtraArgs={"ContentType": "application/zip", "Metadata": dict(metadados)},
        )

    def metadados(self, chave: str) -> Mapping[str, str] | None:
        try:
            resposta = self._cliente.head_object(Bucket=self._bucket, Key=chave)
        except ClientError as erro:
            if _codigo(erro) in _AUSENTE:
                return None
            raise
        return resposta.get("Metadata", {})
