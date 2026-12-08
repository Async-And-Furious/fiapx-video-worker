import threading
import uuid
from collections.abc import Mapping

import pytest

from tests.fakes import ArmazenamentoEmMemoria, FilaEmMemoria, PublicadorEmMemoria
from tests.mensagens import USER_ID, solicitacao_json
from video_worker.application.portas import Mensagem
from video_worker.application.tratar_dlq import VISIBILIDADE_MAXIMA_S, TratadorDaDlq
from video_worker.domain.eventos import TipoEvento


def receber_um(dlq: FilaEmMemoria) -> Mensagem:
    [mensagem] = dlq.receber(1, 0)
    return mensagem


def test_mensagem_na_dlq_vira_video_falhou_por_tentativas_esgotadas_e_e_apagada() -> None:
    dlq, publicador = FilaEmMemoria(), PublicadorEmMemoria()
    video_id = str(uuid.uuid4())
    message_id = dlq.enviar(solicitacao_json(video_id))
    tratador = TratadorDaDlq(dlq, publicador, ArmazenamentoEmMemoria())

    tratador.tratar(receber_um(dlq))

    [evento] = publicador.eventos
    assert evento.event_type is TipoEvento.VIDEO_FALHOU
    assert evento.video_id == video_id
    assert evento.payload["codigo"] == "TENTATIVAS_ESGOTADAS"
    assert dlq.apagada(message_id)


def test_se_o_zip_ja_existe_republica_video_processado() -> None:
    dlq, publicador = FilaEmMemoria(), PublicadorEmMemoria()
    video_id = str(uuid.uuid4())
    chave = f"zips/{USER_ID}/{video_id}.zip"
    armazenamento = ArmazenamentoEmMemoria({chave: b"zip"})
    armazenamento.metadados_gravados[chave] = {"frames": "12"}
    message_id = dlq.enviar(solicitacao_json(video_id))

    TratadorDaDlq(dlq, publicador, armazenamento).tratar(receber_um(dlq))

    assert publicador.eventos[0].event_type is TipoEvento.VIDEO_PROCESSADO
    assert publicador.eventos[0].payload == {"chaveZip": chave, "qtdFrames": 12}
    assert dlq.apagada(message_id)


def test_mensagem_fora_do_contrato_fica_na_dlq_escondida(caplog: pytest.LogCaptureFixture) -> None:
    dlq, publicador = FilaEmMemoria(), PublicadorEmMemoria()
    message_id = dlq.enviar("lixo")
    mensagem = receber_um(dlq)

    TratadorDaDlq(dlq, publicador, ArmazenamentoEmMemoria()).tratar(mensagem)

    assert publicador.eventos == []
    assert not dlq.apagada(message_id)
    assert not dlq.visivel(message_id)
    dlq.alterar_visibilidade(mensagem, 0)  # o mesmo receipt continua válido: foi só escondida
    assert dlq.visivel(message_id)
    assert VISIBILIDADE_MAXIMA_S == 43_200
    assert "mantida para análise" in caplog.text


def test_falha_ao_publicar_mantem_a_mensagem_na_dlq_com_espera_crescente(
    caplog: pytest.LogCaptureFixture,
) -> None:
    dlq = FilaEmMemoria(visibilidade_padrao_s=0)
    message_id = dlq.enviar(solicitacao_json())
    tratador = TratadorDaDlq(dlq, PublicadorEmMemoria(falhar=True), ArmazenamentoEmMemoria())
    esperas: list[object] = []

    tratador.tratar(receber_um(dlq))
    esperas.append(caplog.records[-1].__dict__["proxima_tentativa_s"])
    dlq.alterar_visibilidade(Mensagem(message_id, f"{message_id}#1", ""), 0)
    tratador.tratar(receber_um(dlq))
    esperas.append(caplog.records[-1].__dict__["proxima_tentativa_s"])

    assert not dlq.apagada(message_id)
    assert not dlq.visivel(message_id)  # adiada, e não de volta em ~30 s
    assert esperas == [60, 120]


def test_falha_ao_consultar_o_zip_nao_publica_nada_e_adia_a_mensagem(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Zip gravado, mas o HeadObject falha: não pode virar VideoFalhou (ADR-0003 §5)."""
    dlq, publicador = FilaEmMemoria(visibilidade_padrao_s=0), PublicadorEmMemoria()
    video_id = str(uuid.uuid4())
    chave = f"zips/{USER_ID}/{video_id}.zip"
    armazenamento = ArmazenamentoEmMemoria({chave: b"zip"})
    armazenamento.metadados_gravados[chave] = {"frames": "12"}
    message_id = dlq.enviar(solicitacao_json(video_id))

    def falha_no_head(_chave: str) -> Mapping[str, str] | None:
        raise ConnectionError("InternalError no HeadObject")

    monkeypatch.setattr(armazenamento, "metadados", falha_no_head)

    TratadorDaDlq(dlq, publicador, armazenamento).tratar(receber_um(dlq))

    assert publicador.eventos == []
    assert not dlq.apagada(message_id)
    assert not dlq.visivel(message_id)  # adiada com espera crescente


def test_falha_ao_esconder_mensagem_invalida_e_so_registrada(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    dlq = FilaEmMemoria()
    dlq.enviar("lixo")
    mensagem = receber_um(dlq)

    def falhar(*_: object) -> None:
        raise ConnectionError

    monkeypatch.setattr(dlq, "alterar_visibilidade", falhar)
    TratadorDaDlq(dlq, PublicadorEmMemoria(), ArmazenamentoEmMemoria()).tratar(mensagem)

    assert "falha ao adiar" in caplog.text


def test_loop_trata_as_mensagens_e_sobrevive_a_erro_de_recebimento(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("video_worker.application.tratar_dlq.ESPERA_APOS_ERRO_S", 0.01)
    dlq, publicador = FilaEmMemoria(), PublicadorEmMemoria()
    ids = [dlq.enviar(solicitacao_json()) for _ in range(3)]
    receber = dlq.receber
    chamadas = {"n": 0}

    def receber_instavel(maximo: int, espera_s: int) -> list[Mensagem]:
        chamadas["n"] += 1
        if chamadas["n"] == 1:
            raise ConnectionError
        return receber(maximo, espera_s)

    monkeypatch.setattr(dlq, "receber", receber_instavel)
    parar = threading.Event()
    thread = threading.Thread(
        target=TratadorDaDlq(dlq, publicador, ArmazenamentoEmMemoria(), 0).executar, args=(parar,)
    )
    thread.start()
    try:
        for _ in range(200):
            if all(dlq.apagada(i) for i in ids):
                break
            threading.Event().wait(0.01)
    finally:
        parar.set()
        thread.join(5)

    assert len(publicador.eventos) == 3


def test_para_de_tratar_o_lote_quando_recebe_o_sinal(monkeypatch: pytest.MonkeyPatch) -> None:
    dlq, publicador = FilaEmMemoria(), PublicadorEmMemoria()
    for _ in range(3):
        dlq.enviar(solicitacao_json())
    parar = threading.Event()
    receber = dlq.receber

    def receber_e_parar(maximo: int, espera_s: int) -> list[Mensagem]:
        mensagens = receber(maximo, espera_s)
        parar.set()
        return mensagens

    monkeypatch.setattr(dlq, "receber", receber_e_parar)
    TratadorDaDlq(dlq, publicador, ArmazenamentoEmMemoria(), 0).executar(parar)

    assert publicador.eventos == []
