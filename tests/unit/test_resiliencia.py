"""Critérios de aceite da fiapx-video-api#24, com consumidor, caso de uso e filas juntos."""

import threading
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

from tests.fakes import ArmazenamentoEmMemoria, ExtratorFalso, FilaEmMemoria, PublicadorEmMemoria
from tests.mensagens import solicitacao_json
from video_worker.application.consumidor import ConsumidorDeJobs, OpcoesDoConsumidor
from video_worker.application.processar_video import ProcessarVideo
from video_worker.application.tratar_dlq import TratadorDaDlq
from video_worker.domain.erros import VideoInvalido
from video_worker.domain.eventos import SolicitacaoDeProcessamento, TipoEvento
from video_worker.domain.video import LimitesDoVideo

OPCOES = OpcoesDoConsumidor(
    concorrencia=1, espera_long_polling_s=0, prazo_desligamento_s=2, publicar_iniciado=False
)


def esperar(condicao: Callable[[], bool], timeout: float = 10.0) -> None:
    limite = time.monotonic() + timeout
    while not condicao():
        assert time.monotonic() < limite, "condição não atingida no tempo"
        time.sleep(0.01)


@contextmanager
def rodando(*alvos: Callable[[threading.Event], None]) -> Iterator[None]:
    parar = threading.Event()
    threads = [threading.Thread(target=alvo, args=(parar,)) for alvo in alvos]
    for thread in threads:
        thread.start()
    try:
        yield
    finally:
        parar.set()
        for thread in threads:
            thread.join(10)


def montar(
    tmp_path: Path, video_id: str, extrator: ExtratorFalso
) -> tuple[ProcessarVideo, ArmazenamentoEmMemoria, PublicadorEmMemoria]:
    solicitacao = SolicitacaoDeProcessamento.do_json(solicitacao_json(video_id))
    armazenamento = ArmazenamentoEmMemoria({solicitacao.chave_video: b"video"})
    publicador = PublicadorEmMemoria()
    processar = ProcessarVideo(armazenamento, extrator, publicador, LimitesDoVideo(), str(tmp_path))
    return processar, armazenamento, publicador


def test_mesma_mensagem_duas_vezes_um_processamento_e_dois_video_processado_iguais(
    tmp_path: Path,
) -> None:
    video_id = str(uuid.uuid4())
    extrator = ExtratorFalso(frames=5)
    processar, _, publicador = montar(tmp_path, video_id, extrator)
    fila = FilaEmMemoria()
    corpo = solicitacao_json(video_id)
    ids = [fila.enviar(corpo), fila.enviar(corpo)]  # duplicata do SQS (at-least-once)

    with rodando(ConsumidorDeJobs(fila, publicador, processar, OPCOES).executar):
        esperar(lambda: all(fila.apagada(i) for i in ids))

    assert extrator.extracoes == 1
    primeiro, segundo = publicador.eventos
    assert primeiro.event_type is segundo.event_type is TipoEvento.VIDEO_PROCESSADO
    assert primeiro.payload == segundo.payload


def test_video_corrompido_um_unico_video_falhou_sem_retentativa(tmp_path: Path) -> None:
    video_id = str(uuid.uuid4())
    processar, _, publicador = montar(tmp_path, video_id, ExtratorFalso(erro=VideoInvalido("x")))
    fila = FilaEmMemoria(visibilidade_padrao_s=0.05)
    message_id = fila.enviar(solicitacao_json(video_id))

    with rodando(ConsumidorDeJobs(fila, publicador, processar, OPCOES).executar):
        esperar(lambda: fila.apagada(message_id))
        time.sleep(0.2)  # tempo para uma eventual reentrega aparecer

    assert fila.recebimentos(message_id) == 1
    [evento] = publicador.eventos
    assert evento.event_type is TipoEvento.VIDEO_FALHOU
    assert evento.payload["codigo"] == "VIDEO_INVALIDO"


def test_erro_passageiro_e_reprocessado_e_ao_esgotar_vira_video_falhou_pela_dlq(
    tmp_path: Path,
) -> None:
    video_id = str(uuid.uuid4())
    processar, armazenamento, publicador = montar(tmp_path, video_id, ExtratorFalso())
    armazenamento.falhar_download = ConnectionError("S3 fora")
    dlq = FilaEmMemoria()
    fila = FilaEmMemoria(visibilidade_padrao_s=0.05, dlq=dlq, max_recebimentos=3)
    fila.enviar(solicitacao_json(video_id))
    consumidor = ConsumidorDeJobs(fila, publicador, processar, OPCOES)
    tratador = TratadorDaDlq(dlq, publicador, armazenamento, espera_long_polling_s=0)

    with rodando(consumidor.executar, tratador.executar):
        esperar(lambda: any(e.event_type is TipoEvento.VIDEO_FALHOU for e in publicador.eventos))
        esperar(lambda: dlq.pendentes() == 0)

    assert armazenamento.downloads == 3  # maxReceiveCount tentativas antes da DLQ
    [evento] = publicador.eventos
    assert evento.video_id == video_id
    assert evento.payload["codigo"] == "TENTATIVAS_ESGOTADAS"
    assert fila.pendentes() == 0
