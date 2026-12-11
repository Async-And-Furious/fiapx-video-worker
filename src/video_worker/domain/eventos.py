"""Envelope e eventos trocados com a video-api.

Contratos em ``fiapx-video-api/docs/architecture/event-catalog.md`` e
``docs/contracts/events/*.v1.schema.json``.
"""

import json
import re
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

from video_worker.domain.erros import MOTIVOS, CodigoDeErro


class TipoEvento(StrEnum):
    VIDEO_PROCESSAMENTO_SOLICITADO = "VideoProcessamentoSolicitado"
    VIDEO_PROCESSAMENTO_INICIADO = "VideoProcessamentoIniciado"
    VIDEO_PROCESSADO = "VideoProcessado"
    VIDEO_FALHOU = "VideoFalhou"


VERSAO_SCHEMA = 1


class MensagemInvalida(ValueError):
    """O corpo da mensagem não segue o contrato. Não adianta tentar de novo."""


def _agora() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


@dataclass(frozen=True, slots=True)
class Envelope:
    event_type: TipoEvento
    video_id: str
    user_id: str
    # Any, e não object: o payload é JSON livre por tipo de evento, e quem o lê
    # (do_envelope de cada evento) valida campo a campo com isinstance.
    payload: Mapping[str, Any]
    schema_version: int = VERSAO_SCHEMA
    event_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    occurred_at: str = field(default_factory=_agora)

    def para_json(self) -> str:
        return json.dumps(
            {
                "eventId": self.event_id,
                "eventType": str(self.event_type),
                "schemaVersion": self.schema_version,
                "videoId": self.video_id,
                "userId": self.user_id,
                "occurredAt": self.occurred_at,
                "payload": dict(self.payload),
            },
            ensure_ascii=False,
        )

    @classmethod
    def do_json(cls, corpo: str) -> Envelope:
        try:
            dados = json.loads(corpo)
        except json.JSONDecodeError as erro:
            raise MensagemInvalida(f"corpo não é JSON: {erro.msg}") from erro
        except RecursionError as erro:
            raise MensagemInvalida("corpo JSON aninhado demais") from erro
        if not isinstance(dados, dict):
            raise MensagemInvalida("corpo não é um objeto JSON")
        faltando = [
            campo
            for campo in (
                "eventId",
                "eventType",
                "schemaVersion",
                "videoId",
                "userId",
                "occurredAt",
                "payload",
            )
            if campo not in dados
        ]
        if faltando:
            raise MensagemInvalida(f"campos ausentes no envelope: {', '.join(faltando)}")
        try:
            tipo = TipoEvento(dados["eventType"])
        except ValueError as erro:
            raise MensagemInvalida(f"eventType desconhecido: {dados['eventType']!r}") from erro
        if not isinstance(dados["payload"], dict):
            raise MensagemInvalida("payload deve ser um objeto")
        # type() e não isinstance(): em Python, True é um int.
        if type(dados["schemaVersion"]) is not int:
            raise MensagemInvalida("schemaVersion deve ser inteiro")
        video_id = _uuid(dados["videoId"], "videoId")
        event_id = _uuid(dados["eventId"], "eventId")
        occurred_at = _data_hora(dados["occurredAt"])
        user_id = dados["userId"]
        if not isinstance(user_id, str) or not user_id.strip():
            raise MensagemInvalida("userId ausente")
        return cls(
            event_type=tipo,
            video_id=video_id,
            user_id=user_id,
            payload=dados["payload"],
            schema_version=dados["schemaVersion"],
            event_id=event_id,
            occurred_at=occurred_at,
        )


_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.IGNORECASE)


def _uuid(valor: object, campo: str) -> str:
    """Valida o formato ``8-4-4-4-12`` do schema, mas devolve a string como veio.

    ``uuid.UUID`` aceitaria também ``urn:uuid:...`` e ``{...}``, que o JSON Schema
    recusa. Normalizar (minúsculas) faria o ``videoId`` divergir da ``chaveVideo`` e
    dos eventos que a video-api espera de volta.
    """
    if not isinstance(valor, str) or not _UUID.fullmatch(valor):
        raise MensagemInvalida(f"{campo} não é um UUID: {valor!r}")
    return valor


def _data_hora(valor: object) -> str:
    """Valida que ``occurredAt`` é data e hora ISO 8601 com fuso (``date-time`` do schema).

    Devolve a string como veio.
    """
    if not isinstance(valor, str):
        raise MensagemInvalida(f"occurredAt não é data e hora: {valor!r}")
    try:
        momento = datetime.fromisoformat(valor)
    except ValueError as erro:
        raise MensagemInvalida(f"occurredAt não é data e hora: {valor!r}") from erro
    # fromisoformat aceita só a data, que vira meia-noite sem fuso: as duas checagens
    # recusam esse caso e a hora sem fuso.
    if "T" not in valor.upper() or momento.tzinfo is None:
        raise MensagemInvalida(f"occurredAt sem hora ou sem fuso: {valor!r}")
    return valor


@dataclass(frozen=True, slots=True)
class SolicitacaoDeProcessamento:
    """Payload de ``VideoProcessamentoSolicitado`` v1, já validado."""

    video_id: str
    user_id: str
    chave_video: str
    event_id: str

    @classmethod
    def do_envelope(cls, envelope: Envelope) -> SolicitacaoDeProcessamento:
        if envelope.event_type is not TipoEvento.VIDEO_PROCESSAMENTO_SOLICITADO:
            raise MensagemInvalida(f"evento inesperado na fila de jobs: {envelope.event_type}")
        if envelope.schema_version != VERSAO_SCHEMA:
            raise MensagemInvalida(f"schemaVersion não suportada: {envelope.schema_version}")
        if "/" in envelope.user_id:
            # O userId vira segmento das chaves do S3 (videos/ e zips/); com barra, a
            # chaveZip sairia do padrão do schema (^zips/[^/]+/[^/]+\.zip$).
            raise MensagemInvalida(f"userId com barra: {envelope.user_id!r}")
        if envelope.user_id in {".", ".."}:
            # Casaria com o schema, mas tiraria a chave do layout por usuário
            # (zips/../<videoId>.zip): o S3 não normaliza a chave.
            raise MensagemInvalida(f"userId inválido: {envelope.user_id!r}")
        chave = envelope.payload.get("chaveVideo")
        prefixo = f"videos/{envelope.user_id}/{envelope.video_id}/"
        # A chave precisa ser do próprio vídeo: impede que uma mensagem aponte para o
        # arquivo de outro usuário ou para fora de videos/ (layout da fiapx-video-api#4).
        if (
            not isinstance(chave, str)
            or not chave.startswith(prefixo)
            or len(chave) == len(prefixo)
        ):
            raise MensagemInvalida(f"chaveVideo fora do layout {prefixo}<arquivo>: {chave!r}")
        return cls(
            video_id=envelope.video_id,
            user_id=envelope.user_id,
            chave_video=chave,
            event_id=envelope.event_id,
        )

    @classmethod
    def do_json(cls, corpo: str) -> SolicitacaoDeProcessamento:
        return cls.do_envelope(Envelope.do_json(corpo))


def processamento_iniciado(solicitacao: SolicitacaoDeProcessamento, tentativa: int) -> Envelope:
    return Envelope(
        event_type=TipoEvento.VIDEO_PROCESSAMENTO_INICIADO,
        video_id=solicitacao.video_id,
        user_id=solicitacao.user_id,
        payload={"tentativa": tentativa},
    )


def video_processado(
    solicitacao: SolicitacaoDeProcessamento, chave_zip: str, qtd_frames: int
) -> Envelope:
    return Envelope(
        event_type=TipoEvento.VIDEO_PROCESSADO,
        video_id=solicitacao.video_id,
        user_id=solicitacao.user_id,
        payload={"chaveZip": chave_zip, "qtdFrames": qtd_frames},
    )


def video_falhou(solicitacao: SolicitacaoDeProcessamento, codigo: CodigoDeErro) -> Envelope:
    return Envelope(
        event_type=TipoEvento.VIDEO_FALHOU,
        video_id=solicitacao.video_id,
        user_id=solicitacao.user_id,
        payload={"codigo": str(codigo), "motivo": MOTIVOS[codigo]},
    )
