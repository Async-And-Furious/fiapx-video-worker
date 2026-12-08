import threading
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING

import boto3
import pytest
from moto import mock_aws

from video_worker.adapters.aws import cliente_s3
from video_worker.adapters.s3 import ArmazenamentoS3
from video_worker.application.portas import JobCancelado

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

pytestmark = pytest.mark.integracao


@pytest.fixture
def s3(monkeypatch: pytest.MonkeyPatch) -> Iterator[S3Client]:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "teste")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "teste")
    with mock_aws():
        boto3.client("s3", region_name="us-east-1").create_bucket(Bucket="bucket")
        yield cliente_s3("us-east-1")


def test_baixa_para_o_disco_e_envia_com_metadados(s3: S3Client, tmp_path: Path) -> None:
    cliente = boto3.client("s3", region_name="us-east-1")
    cliente.put_object(Bucket="bucket", Key="videos/u/v/a.mp4", Body=b"video")
    armazenamento = ArmazenamentoS3(s3, "bucket")

    destino = tmp_path / "video.mp4"
    armazenamento.baixar("videos/u/v/a.mp4", destino, threading.Event())
    origem = tmp_path / "frames.zip"
    origem.write_bytes(b"zip")
    armazenamento.enviar(origem, "zips/u/v.zip", {"frames": "7"})

    assert destino.read_bytes() == b"video"
    cabecalho = cliente.head_object(Bucket="bucket", Key="zips/u/v.zip")
    assert cabecalho["Metadata"] == {"frames": "7"}
    assert cabecalho["ContentType"] == "application/zip"


class CanceladoDepoisDoInicio(threading.Event):
    """Não está marcado na checagem inicial; passa a estar no meio da transferência."""

    def __init__(self) -> None:
        super().__init__()
        self.consultas = 0

    def is_set(self) -> bool:
        self.consultas += 1
        return self.consultas > 1


def test_download_observa_o_cancelamento_no_meio(s3: S3Client, tmp_path: Path) -> None:
    s3.put_object(Bucket="bucket", Key="videos/u/v/a.mp4", Body=b"x" * 1024)
    cancelar = CanceladoDepoisDoInicio()

    with pytest.raises(JobCancelado):
        ArmazenamentoS3(s3, "bucket").baixar("videos/u/v/a.mp4", tmp_path / "v.mp4", cancelar)

    # A consulta que cancelou veio do callback do boto3, durante a transferência.
    assert cancelar.consultas >= 2


def test_download_cancelado_antes_de_comecar(s3: S3Client, tmp_path: Path) -> None:
    cancelar = threading.Event()
    cancelar.set()

    with pytest.raises(JobCancelado):
        ArmazenamentoS3(s3, "bucket").baixar("videos/u/v/a.mp4", tmp_path / "v.mp4", cancelar)
