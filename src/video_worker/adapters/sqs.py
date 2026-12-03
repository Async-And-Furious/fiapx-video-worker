"""Adaptadores do Amazon SQS: fila de consumo e publicador de eventos."""

from typing import TYPE_CHECKING

from video_worker.application.portas import Mensagem
from video_worker.domain.eventos import Envelope

if TYPE_CHECKING:
    from mypy_boto3_sqs import SQSClient

LIMITE_SQS_POR_RECEBIMENTO = 10


class FilaSqs:
    def __init__(self, cliente: SQSClient, url: str) -> None:
        self._cliente = cliente
        self._url = url

    def receber(self, maximo: int, espera_s: int) -> list[Mensagem]:
        resposta = self._cliente.receive_message(
            QueueUrl=self._url,
            MaxNumberOfMessages=max(1, min(maximo, LIMITE_SQS_POR_RECEBIMENTO)),
            WaitTimeSeconds=espera_s,
            MessageSystemAttributeNames=["ApproximateReceiveCount"],
        )
        return [
            Mensagem(
                message_id=item["MessageId"],
                receipt_handle=item["ReceiptHandle"],
                corpo=item["Body"],
                tentativa=int(item.get("Attributes", {}).get("ApproximateReceiveCount", "1")),
            )
            for item in resposta.get("Messages", [])
        ]

    def apagar(self, mensagem: Mensagem) -> None:
        self._cliente.delete_message(QueueUrl=self._url, ReceiptHandle=mensagem.receipt_handle)

    def alterar_visibilidade(self, mensagem: Mensagem, segundos: int) -> None:
        self._cliente.change_message_visibility(
            QueueUrl=self._url,
            ReceiptHandle=mensagem.receipt_handle,
            VisibilityTimeout=segundos,
        )


class PublicadorSqs:
    """Publica o envelope no corpo; ``eventType`` e ``schemaVersion`` também como atributos."""

    def __init__(self, cliente: SQSClient, url: str) -> None:
        self._cliente = cliente
        self._url = url

    def publicar(self, evento: Envelope) -> None:
        self._cliente.send_message(
            QueueUrl=self._url,
            MessageBody=evento.para_json(),
            MessageAttributes={
                "eventType": {"DataType": "String", "StringValue": str(evento.event_type)},
                "schemaVersion": {"DataType": "Number", "StringValue": str(evento.schema_version)},
            },
        )
