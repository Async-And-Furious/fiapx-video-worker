import json
import uuid

import pytest

from tests.mensagens import USER_ID, solicitacao_json
from video_worker.domain.eventos import (
    Envelope,
    MensagemInvalida,
    SolicitacaoDeProcessamento,
    TipoEvento,
    processamento_iniciado,
)


def test_le_a_solicitacao_do_contrato_v1() -> None:
    video_id = str(uuid.uuid4())

    solicitacao = SolicitacaoDeProcessamento.do_json(solicitacao_json(video_id))

    assert solicitacao.video_id == video_id
    assert solicitacao.user_id == USER_ID
    assert solicitacao.chave_video == f"videos/{USER_ID}/{video_id}/video.mp4"


def test_envelope_ida_e_volta_preserva_os_campos() -> None:
    original = Envelope(TipoEvento.VIDEO_PROCESSADO, str(uuid.uuid4()), "u", {"qtdFrames": 3})

    lido = Envelope.do_json(original.para_json())

    assert lido == original
    dados = json.loads(original.para_json())
    assert set(dados) == {
        "eventId",
        "eventType",
        "schemaVersion",
        "videoId",
        "userId",
        "occurredAt",
        "payload",
    }
    assert dados["occurredAt"].endswith("Z")


def test_processamento_iniciado_leva_a_tentativa() -> None:
    solicitacao = SolicitacaoDeProcessamento.do_json(solicitacao_json())

    evento = processamento_iniciado(solicitacao, tentativa=3)

    assert evento.event_type is TipoEvento.VIDEO_PROCESSAMENTO_INICIADO
    assert evento.video_id == solicitacao.video_id
    assert evento.user_id == solicitacao.user_id
    assert evento.payload == {"tentativa": 3}


@pytest.mark.parametrize(
    ("corpo", "trecho"),
    [
        ("não é json", "não é JSON"),
        ("[1, 2]", "não é um objeto"),
        (json.dumps({"eventType": "VideoProcessamentoSolicitado"}), "campos ausentes"),
        (solicitacao_json(eventType="Outro"), "eventType desconhecido"),
        (solicitacao_json(eventType="VideoProcessado"), "evento inesperado"),
        (solicitacao_json(schemaVersion=2), "schemaVersion não suportada"),
        (solicitacao_json(schemaVersion="1"), "deve ser inteiro"),
        (solicitacao_json(videoId="abc"), "não é um UUID"),
        (solicitacao_json(schemaVersion=True), "deve ser inteiro"),
        (solicitacao_json(eventId=123), "eventId não é um UUID"),
        (solicitacao_json(eventId="abc"), "eventId não é um UUID"),
        (solicitacao_json(occurredAt="nao"), "occurredAt não é data e hora"),
        (solicitacao_json(occurredAt=0), "occurredAt não é data e hora"),
        (solicitacao_json(occurredAt="2026-12-03"), "sem hora ou sem fuso"),
        (solicitacao_json(occurredAt="2026-12-03T14:32:07"), "sem hora ou sem fuso"),
        (solicitacao_json(f"urn:uuid:{uuid.uuid4()}"), "videoId não é um UUID"),
        (solicitacao_json(f"{{{uuid.uuid4()}}}"), "videoId não é um UUID"),
        (solicitacao_json(userId=" "), "userId ausente"),
        (solicitacao_json(payload=[]), "payload deve ser um objeto"),
        (solicitacao_json(payload={}), "chaveVideo fora do layout"),
        (
            solicitacao_json(payload={"chaveVideo": "videos/outro-usuario/x/v.mp4"}),
            "fora do layout",
        ),
    ],
)
def test_rejeita_mensagem_fora_do_contrato(corpo: str, trecho: str) -> None:
    with pytest.raises(MensagemInvalida, match=trecho):
        SolicitacaoDeProcessamento.do_json(corpo)


def test_rejeita_user_id_com_barra() -> None:
    video_id = str(uuid.uuid4())
    corpo = solicitacao_json(
        video_id, userId="a/b", payload={"chaveVideo": f"videos/a/b/{video_id}/x.mp4"}
    )

    with pytest.raises(MensagemInvalida, match="userId com barra"):
        SolicitacaoDeProcessamento.do_json(corpo)


@pytest.mark.parametrize("user_id", [".", ".."])
def test_rejeita_user_id_que_sai_do_layout_por_usuario(user_id: str) -> None:
    video_id = str(uuid.uuid4())
    corpo = solicitacao_json(
        video_id, userId=user_id, payload={"chaveVideo": f"videos/{user_id}/{video_id}/x.mp4"}
    )

    with pytest.raises(MensagemInvalida, match="userId inválido"):
        SolicitacaoDeProcessamento.do_json(corpo)


def test_json_aninhado_demais_vira_mensagem_invalida(monkeypatch: pytest.MonkeyPatch) -> None:
    # A profundidade que estoura a pilha depende da plataforma (no Linux do CI,
    # "[" * 100_000 ainda não estoura); o teste força o RecursionError.
    def estourar(_corpo: str) -> object:
        raise RecursionError

    monkeypatch.setattr("video_worker.domain.eventos.json.loads", estourar)

    with pytest.raises(MensagemInvalida, match="aninhado demais"):
        SolicitacaoDeProcessamento.do_json(solicitacao_json())


def test_aceita_uuid_em_maiusculas_e_preserva_como_veio() -> None:
    video_id = str(uuid.uuid4()).upper()

    assert SolicitacaoDeProcessamento.do_json(solicitacao_json(video_id)).video_id == video_id


def test_rejeita_chave_que_e_so_o_prefixo() -> None:
    video_id = str(uuid.uuid4())
    corpo = solicitacao_json(video_id, payload={"chaveVideo": f"videos/{USER_ID}/{video_id}/"})

    with pytest.raises(MensagemInvalida):
        SolicitacaoDeProcessamento.do_json(corpo)


def test_video_id_em_maiusculas_e_aceito_e_preservado() -> None:
    video_id = str(uuid.uuid4()).upper()

    solicitacao = SolicitacaoDeProcessamento.do_json(solicitacao_json(video_id))

    assert solicitacao.video_id == video_id
    assert processamento_iniciado(solicitacao, 1).video_id == video_id


def test_video_id_que_nao_e_texto_e_recusado() -> None:
    with pytest.raises(MensagemInvalida, match="não é um UUID"):
        SolicitacaoDeProcessamento.do_json(solicitacao_json(videoId=123))
