"""Critério de aceite da #23: um vídeo de 10 s gera um zip com 10 imagens no S3."""

import io
import shutil
import threading
import uuid
import zipfile
from pathlib import Path

import boto3
import pytest
from moto import mock_aws

from tests.fakes import PublicadorEmMemoria
from tests.mensagens import USER_ID, solicitacao_json
from video_worker.adapters.aws import cliente_s3
from video_worker.adapters.ffmpeg import ExtratorFfmpeg
from video_worker.adapters.s3 import ArmazenamentoS3
from video_worker.application.processar_video import ProcessarVideo
from video_worker.domain.eventos import SolicitacaoDeProcessamento
from video_worker.domain.video import LimitesDoVideo

pytestmark = [
    pytest.mark.integracao,
    pytest.mark.skipif(shutil.which("ffmpeg") is None, reason="ffmpeg não instalado"),
]

VIDEO_10S = Path(__file__).parent.parent / "fixtures" / "video-10s.mp4"


def test_video_de_10_s_vira_zip_com_10_imagens_no_s3(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "teste")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "teste")
    video_id = str(uuid.uuid4())
    solicitacao = SolicitacaoDeProcessamento.do_json(solicitacao_json(video_id))
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket="bucket")
        s3.upload_file(str(VIDEO_10S), "bucket", solicitacao.chave_video)
        publicador = PublicadorEmMemoria()
        ProcessarVideo(
            ArmazenamentoS3(cliente_s3("us-east-1"), "bucket"),
            ExtratorFfmpeg(timeout_s=60),
            publicador,
            limites=LimitesDoVideo(),
            diretorio_temporario=str(tmp_path),
        ).processar(solicitacao, threading.Event(), tentativa=1)

        objeto = s3.get_object(Bucket="bucket", Key=f"zips/{USER_ID}/{video_id}.zip")
        conteudo = objeto["Body"].read()

    with zipfile.ZipFile(io.BytesIO(conteudo)) as arquivo_zip:
        assert len(arquivo_zip.namelist()) == 10
    assert objeto["Metadata"] == {"frames": "10"}
    assert publicador.eventos[0].payload["qtdFrames"] == 10
    assert list(tmp_path.iterdir()) == []
