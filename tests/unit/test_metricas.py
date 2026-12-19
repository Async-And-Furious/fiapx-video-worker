"""Eventos de negócio para a New Relic (fiapx-video-api#28)."""

import threading
import uuid
from pathlib import Path

import pytest

from tests.fakes import (
    ArmazenamentoEmMemoria,
    ExtratorFalso,
    FilaEmMemoria,
    MetricasEmMemoria,
    PublicadorEmMemoria,
)
from tests.mensagens import USER_ID, solicitacao_json
from video_worker.application.processar_video import ProcessarVideo
from video_worker.application.tratar_dlq import TratadorDaDlq
from video_worker.domain.eventos import SolicitacaoDeProcessamento
from video_worker.domain.video import LimitesDoVideo


@pytest.fixture
def solicitacao() -> SolicitacaoDeProcessamento:
    return SolicitacaoDeProcessamento.do_json(solicitacao_json(str(uuid.uuid4())))


def processar(
    tmp_path: Path,
    solicitacao: SolicitacaoDeProcessamento,
    extrator: ExtratorFalso,
    armazenamento: ArmazenamentoEmMemoria | None = None,
) -> tuple[MetricasEmMemoria, ArmazenamentoEmMemoria]:
    armazenamento = armazenamento or ArmazenamentoEmMemoria(
        {solicitacao.chave_video: b"bytes do video"}
    )
    metricas = MetricasEmMemoria()
    ProcessarVideo(
        armazenamento,
        extrator,
        PublicadorEmMemoria(),
        LimitesDoVideo(),
        str(tmp_path),
        metricas=metricas,
    ).processar(solicitacao, threading.Event(), tentativa=1)
    return metricas, armazenamento


def test_video_processado_registra_duracao_frames_e_tamanho_do_zip(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento
) -> None:
    metricas, armazenamento = processar(tmp_path, solicitacao, ExtratorFalso(frames=10))

    [evento] = metricas.processados
    chave = f"zips/{USER_ID}/{solicitacao.video_id}.zip"
    assert evento["video_id"] == solicitacao.video_id
    assert evento["qtd_frames"] == 10
    assert evento["bytes_zip"] == len(armazenamento.objetos[chave])
    assert isinstance(evento["duracao_ms"], int)
    assert evento["duracao_ms"] >= 0
    assert metricas.falhas == []


def test_republicacao_idempotente_nao_conta_de_novo(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento
) -> None:
    chave = f"zips/{USER_ID}/{solicitacao.video_id}.zip"
    armazenamento = ArmazenamentoEmMemoria({chave: b"zip"})
    armazenamento.metadados_gravados[chave] = {"frames": "12"}
    extrator = ExtratorFalso()

    metricas, _ = processar(tmp_path, solicitacao, extrator, armazenamento)

    assert not extrator.extraiu
    assert metricas.processados == []
    assert metricas.falhas == []


@pytest.mark.parametrize(
    ("extrator", "codigo"),
    [
        (ExtratorFalso(frames=0), "SEM_FRAMES"),
        (ExtratorFalso(duracao_s=901), "VIDEO_INVALIDO"),
    ],
    ids=["sem-frames", "video-invalido"],
)
def test_erro_permanente_registra_a_falha_com_o_codigo(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento, extrator: ExtratorFalso, codigo: str
) -> None:
    metricas, _ = processar(tmp_path, solicitacao, extrator)

    assert metricas.falhas == [{"video_id": solicitacao.video_id, "codigo": codigo}]
    assert metricas.processados == []


def test_erro_passageiro_nao_registra_nada(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento
) -> None:
    metricas = MetricasEmMemoria()
    armazenamento = ArmazenamentoEmMemoria({solicitacao.chave_video: b"video"})
    armazenamento.falhar_download = ConnectionError("S3 fora")
    caso_de_uso = ProcessarVideo(
        armazenamento,
        ExtratorFalso(),
        PublicadorEmMemoria(),
        LimitesDoVideo(),
        str(tmp_path),
        metricas=metricas,
    )

    with pytest.raises(ConnectionError):
        caso_de_uso.processar(solicitacao, threading.Event(), tentativa=1)

    assert metricas.processados == []
    assert metricas.falhas == []


def test_dlq_registra_tentativas_esgotadas_mas_nao_a_republicacao() -> None:
    dlq, metricas = FilaEmMemoria(), MetricasEmMemoria()
    esgotado, ja_processado = str(uuid.uuid4()), str(uuid.uuid4())
    chave = f"zips/{USER_ID}/{ja_processado}.zip"
    armazenamento = ArmazenamentoEmMemoria({chave: b"zip"})
    armazenamento.metadados_gravados[chave] = {"frames": "3"}
    dlq.enviar(solicitacao_json(esgotado))
    dlq.enviar(solicitacao_json(ja_processado))
    tratador = TratadorDaDlq(dlq, PublicadorEmMemoria(), armazenamento, metricas=metricas)

    for mensagem in dlq.receber(10, 0):
        tratador.tratar(mensagem)

    assert metricas.falhas == [{"video_id": esgotado, "codigo": "TENTATIVAS_ESGOTADAS"}]
    assert metricas.processados == []
