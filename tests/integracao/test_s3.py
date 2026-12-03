from collections.abc import Iterator
from pathlib import Path

import boto3
import pytest
from moto import mock_aws

from video_worker.adapters.aws import cliente_s3
from video_worker.adapters.s3 import ArmazenamentoS3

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
