from collections.abc import Iterator
from pathlib import Path

import boto3
import pytest
from botocore.exceptions import ClientError
from moto import mock_aws

from video_worker.adapters.aws import cliente_s3
from video_worker.adapters.s3 import ArmazenamentoS3
from video_worker.domain.erros import ArquivoAusente

pytestmark = pytest.mark.integracao


@pytest.fixture
def s3(monkeypatch: pytest.MonkeyPatch) -> Iterator[object]:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "teste")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "teste")
    with mock_aws():
        boto3.client("s3", region_name="us-east-1").create_bucket(Bucket="bucket")
        yield cliente_s3("us-east-1")


def test_baixa_para_o_disco_e_envia_com_metadados(s3: object, tmp_path: Path) -> None:
    cliente = boto3.client("s3", region_name="us-east-1")
    cliente.put_object(Bucket="bucket", Key="videos/u/v/a.mp4", Body=b"video")
    armazenamento = ArmazenamentoS3(s3, "bucket")  # type: ignore[arg-type]

    destino = tmp_path / "video.mp4"
    armazenamento.baixar("videos/u/v/a.mp4", destino)
    origem = tmp_path / "frames.zip"
    origem.write_bytes(b"zip")
    armazenamento.enviar(origem, "zips/u/v.zip", {"frames": "7"})

    assert destino.read_bytes() == b"video"
    cabecalho = cliente.head_object(Bucket="bucket", Key="zips/u/v.zip")
    assert cabecalho["Metadata"] == {"frames": "7"}
    assert cabecalho["ContentType"] == "application/zip"


def test_metadados_de_objeto_ausente_e_none(s3: object) -> None:
    assert ArmazenamentoS3(s3, "bucket").metadados("zips/u/nao-existe.zip") is None  # type: ignore[arg-type]


def test_video_ausente_vira_arquivo_ausente(s3: object, tmp_path: Path) -> None:
    with pytest.raises(ArquivoAusente):
        ArmazenamentoS3(s3, "bucket").baixar("videos/u/v/sumiu.mp4", tmp_path / "v")  # type: ignore[arg-type]


def test_outros_erros_do_s3_propagam_como_passageiros(s3: object, tmp_path: Path) -> None:
    armazenamento = ArmazenamentoS3(s3, "bucket-que-nao-existe")  # type: ignore[arg-type]

    with pytest.raises(ClientError):
        armazenamento.metadados("zips/u/v.zip")
    with pytest.raises(ClientError) as erro:
        armazenamento.baixar("videos/u/v/a.mp4", tmp_path / "v")
    assert not isinstance(erro.value, ArquivoAusente)
