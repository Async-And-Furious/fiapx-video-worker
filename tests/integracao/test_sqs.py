import json
import time
import uuid
from collections.abc import Iterator
from typing import TYPE_CHECKING, cast

import boto3
import pytest
from moto import mock_aws

from video_worker.adapters.aws import cliente_sqs
from video_worker.adapters.sqs import FilaSqs, PublicadorSqs
from video_worker.domain.eventos import Envelope, TipoEvento

if TYPE_CHECKING:
    from mypy_boto3_sqs import SQSClient

pytestmark = pytest.mark.integracao


@pytest.fixture
def sqs(monkeypatch: pytest.MonkeyPatch) -> Iterator[SQSClient]:
    for nome, valor in {
        "AWS_ACCESS_KEY_ID": "teste",
        "AWS_SECRET_ACCESS_KEY": "teste",
        "AWS_DEFAULT_REGION": "us-east-1",
    }.items():
        monkeypatch.setenv(nome, valor)
    with mock_aws():
        yield cliente_sqs("us-east-1", espera_long_polling_s=0)


def criar_fila(sqs: SQSClient, nome: str) -> str:
    return boto3.client("sqs", region_name="us-east-1").create_queue(QueueName=nome)["QueueUrl"]


def test_recebe_com_a_tentativa_e_apaga(sqs: SQSClient) -> None:
    url = criar_fila(sqs, "jobs")
    boto3.client("sqs", region_name="us-east-1").send_message(QueueUrl=url, MessageBody="{}")
    fila = FilaSqs(sqs, url)

    [mensagem] = fila.receber(maximo=5, espera_s=0)
    fila.apagar(mensagem)

    assert mensagem.corpo == "{}"
    assert mensagem.tentativa == 1
    assert fila.receber(maximo=5, espera_s=0) == []


def test_visibilidade_zero_devolve_a_mensagem_na_hora(sqs: SQSClient) -> None:
    url = criar_fila(sqs, "jobs")
    boto3.client("sqs", region_name="us-east-1").send_message(QueueUrl=url, MessageBody="x")
    fila = FilaSqs(sqs, url)

    [mensagem] = fila.receber(maximo=1, espera_s=0)
    assert fila.receber(maximo=1, espera_s=0) == []
    fila.alterar_visibilidade(mensagem, 0)
    [de_novo] = fila.receber(maximo=1, espera_s=0)

    assert de_novo.message_id == mensagem.message_id
    assert de_novo.tentativa == 2


def test_visibilidade_do_recebimento_esconde_a_mensagem(sqs: SQSClient) -> None:
    """A fila nasce com 1 s de visibilidade; o recebimento pede 300 s e vale o pedido."""
    cliente = boto3.client("sqs", region_name="us-east-1")
    url = cliente.create_queue(QueueName="jobs", Attributes={"VisibilityTimeout": "1"})["QueueUrl"]
    cliente.send_message(QueueUrl=url, MessageBody="x")
    fila = FilaSqs(sqs, url, visibilidade_s=300)

    [mensagem] = fila.receber(maximo=1, espera_s=0)
    time.sleep(1.5)  # passou a visibilidade padrão da fila

    assert fila.receber(maximo=1, espera_s=0) == []
    fila.alterar_visibilidade(mensagem, 0)
    assert len(fila.receber(maximo=1, espera_s=0)) == 1


def test_limita_o_pedido_ao_maximo_do_sqs(sqs: SQSClient) -> None:
    url = criar_fila(sqs, "jobs")
    cliente = boto3.client("sqs", region_name="us-east-1")
    for i in range(12):
        cliente.send_message(QueueUrl=url, MessageBody=str(i))

    mensagens = FilaSqs(sqs, url).receber(maximo=50, espera_s=0)

    assert 1 <= len(mensagens) <= 10


def test_publica_envelope_no_corpo_e_tipo_nos_atributos(sqs: SQSClient) -> None:
    url = criar_fila(sqs, "results")
    evento = Envelope(TipoEvento.VIDEO_PROCESSADO, str(uuid.uuid4()), "u", {"qtdFrames": 1})

    PublicadorSqs(sqs, url).publicar(evento)

    recebida = boto3.client("sqs", region_name="us-east-1").receive_message(
        QueueUrl=url, MessageAttributeNames=["All"]
    )["Messages"][0]
    assert json.loads(recebida["Body"])["eventType"] == "VideoProcessado"
    assert recebida["MessageAttributes"]["eventType"]["StringValue"] == "VideoProcessado"
    assert recebida["MessageAttributes"]["schemaVersion"]["StringValue"] == "1"


class ClienteQueRegistra:
    def __init__(self) -> None:
        self.parametros: dict[str, object] = {}

    def receive_message(self, **parametros: object) -> dict[str, object]:
        self.parametros = parametros
        return {}


def test_aplica_a_visibilidade_ja_no_recebimento() -> None:
    cliente = ClienteQueRegistra()

    FilaSqs(cast("SQSClient", cliente), "url", visibilidade_s=300).receber(maximo=2, espera_s=20)

    assert cliente.parametros["VisibilityTimeout"] == 300
    assert cliente.parametros["WaitTimeSeconds"] == 20


def test_sem_visibilidade_configurada_usa_a_da_fila() -> None:
    cliente = ClienteQueRegistra()

    FilaSqs(cast("SQSClient", cliente), "url").receber(maximo=1, espera_s=0)

    assert "VisibilityTimeout" not in cliente.parametros
