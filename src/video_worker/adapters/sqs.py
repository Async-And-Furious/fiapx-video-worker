"""Adaptadores do Amazon SQS: fila de consumo e publicador de eventos."""

from typing import TYPE_CHECKING

from video_worker.application.portas import Mensagem
from video_worker.domain.eventos import Envelope

if TYPE_CHECKING:
    from mypy_boto3_sqs import SQSClient
    from mypy_boto3_sqs.literals import MessageSystemAttributeNameType

LIMITE_SQS_POR_RECEBIMENTO = 10


class FilaSqs:
    def __init__(self, cliente: SQSClient, url: str, visibilidade_s: int | None = None) -> None:
        """``visibilidade_s``: aplicada já no recebimento, sem depender do padrão da fila.

        Sem isso, numa fila com o padrão de 30 s a mensagem voltaria a ficar visível antes
        do primeiro heartbeat, e outro pod pegaria o mesmo vídeo.
        """
        self._cliente = cliente
        self._url = url
        self._visibilidade_s = visibilidade_s

    def receber(self, maximo: int, espera_s: int) -> list[Mensagem]:
        maximo = max(1, min(maximo, LIMITE_SQS_POR_RECEBIMENTO))
        atributos: list[MessageSystemAttributeNameType] = ["ApproximateReceiveCount"]
        if self._visibilidade_s is None:
            resposta = self._cliente.receive_message(
                QueueUrl=self._url,
                MaxNumberOfMessages=maximo,
                WaitTimeSeconds=espera_s,
                MessageSystemAttributeNames=atributos,
            )
        else:
            resposta = self._cliente.receive_message(
                QueueUrl=self._url,
                MaxNumberOfMessages=maximo,
                WaitTimeSeconds=espera_s,
                MessageSystemAttributeNames=atributos,
                VisibilityTimeout=self._visibilidade_s,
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
