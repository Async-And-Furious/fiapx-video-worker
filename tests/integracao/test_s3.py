import threading
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING, cast

import boto3
import pytest
from botocore.exceptions import ClientError
from moto import mock_aws

from video_worker.adapters.aws import cliente_s3
from video_worker.adapters.s3 import ArmazenamentoS3
from video_worker.application.portas import JobCancelado
from video_worker.domain.erros import ArquivoAusente, TipoDeErro, classificar_erro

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


def test_metadados_de_objeto_ausente_e_none(s3: S3Client) -> None:
    assert ArmazenamentoS3(s3, "bucket").metadados("zips/u/nao-existe.zip") is None


def test_le_a_metadata_de_frames_de_um_zip_gravado(s3: S3Client, tmp_path: Path) -> None:
    """Caminho da idempotência com o S3 do moto: zip gravado com x-amz-meta-frames."""
    armazenamento = ArmazenamentoS3(s3, "bucket")
    origem = tmp_path / "frames.zip"
    origem.write_bytes(b"zip")
    armazenamento.enviar(origem, "zips/u/v.zip", {"frames": "12"})

    assert armazenamento.metadados("zips/u/v.zip") == {"frames": "12"}


def test_video_ausente_vira_arquivo_ausente(s3: S3Client, tmp_path: Path) -> None:
    with pytest.raises(ArquivoAusente):
        ArmazenamentoS3(s3, "bucket").baixar(
            "videos/u/v/sumiu.mp4", tmp_path / "v", threading.Event()
        )


def test_outros_erros_do_s3_propagam_como_passageiros(s3: S3Client, tmp_path: Path) -> None:
    armazenamento = ArmazenamentoS3(s3, "bucket-que-nao-existe")

    with pytest.raises(ClientError):
        armazenamento.metadados("zips/u/v.zip")
    with pytest.raises(ClientError) as erro:
        armazenamento.baixar("videos/u/v/a.mp4", tmp_path / "v", threading.Event())
    assert not isinstance(erro.value, ArquivoAusente)


class ClienteComErro:
    def __init__(self, codigo: str) -> None:
        self.codigo = codigo

    def download_file(self, *_: object, **__: object) -> None:
        raise ClientError({"Error": {"Code": self.codigo}}, "HeadObject")


def test_403_no_video_nao_e_arquivo_ausente(tmp_path: Path) -> None:
    """No HEAD, 403 pode ser credencial expirada: tem que ser passageiro."""
    armazenamento = ArmazenamentoS3(cast("S3Client", ClienteComErro("403")), "bucket")

    with pytest.raises(ClientError) as erro:
        armazenamento.baixar("videos/u/v/a.mp4", tmp_path / "v", threading.Event())

    assert not isinstance(erro.value, ArquivoAusente)
    assert classificar_erro(erro.value).tipo is TipoDeErro.PASSAGEIRO


def test_404_no_video_e_arquivo_ausente(tmp_path: Path) -> None:
    armazenamento = ArmazenamentoS3(cast("S3Client", ClienteComErro("404")), "bucket")

    with pytest.raises(ArquivoAusente):
        armazenamento.baixar("videos/u/v/a.mp4", tmp_path / "v", threading.Event())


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
