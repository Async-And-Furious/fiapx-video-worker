"""Correlação nos logs de um job de ponta a ponta, com os fakes (critério de aceite da #27)."""

import json
import re
import sys
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path

import pytest

from tests.fakes import (
    ArmazenamentoEmMemoria,
    ExtratorFalso,
    FilaEmMemoria,
    PublicadorEmMemoria,
    SaidaDeLogs,
)
from tests.mensagens import USER_ID, solicitacao_json
from video_worker.adapters.ffmpeg import ExtratorFfmpeg
from video_worker.application.consumidor import ConsumidorDeJobs, Heartbeat, OpcoesDoConsumidor
from video_worker.application.correlacao import campos_de_correlacao, correlacao
from video_worker.application.portas import Mensagem
from video_worker.application.processar_video import ProcessarVideo
from video_worker.application.tratar_dlq import TratadorDaDlq
from video_worker.domain.eventos import TipoEvento
from video_worker.domain.video import LimitesDoVideo

OPCOES = OpcoesDoConsumidor(
    concorrencia=1,
    visibilidade_s=30,
    intervalo_heartbeat_s=10,
    espera_long_polling_s=0,
    prazo_desligamento_s=2,
)

# Segredos e formatos que nunca podem sair em log (ADR-0007 e a regra de logs do projeto).
# É uma guarda contra regressão: hoje o worker não recebe nem gera URL assinada (não há
# presign em src/) e não lida com token de usuário, então nenhum fluxo produz essas strings.
PROIBIDOS_NO_LOG = (
    "X-Amz-Signature",
    "X-Amz-Credential",
    "Authorization",
    "Bearer",
)
JWT = re.compile(r"eyJ[\w-]+\.[\w-]+\.")


def _esperar(condicao: Callable[[], bool], timeout: float = 10.0) -> None:
    limite = time.monotonic() + timeout
    while not condicao():
        if time.monotonic() > limite:
            raise AssertionError("condição não atingida no tempo")
        time.sleep(0.01)


def _consumir_ate_apagar(
    fila: FilaEmMemoria,
    message_id: str,
    processador: ProcessarVideo,
    publicador: PublicadorEmMemoria,
) -> None:
    """Roda o consumidor de verdade até a mensagem ser apagada, e desliga."""
    consumidor = ConsumidorDeJobs(fila, publicador, processador, OPCOES)
    parar = threading.Event()
    thread = threading.Thread(target=consumidor.executar, args=(parar,))
    thread.start()
    try:
        _esperar(lambda: fila.apagada(message_id))
    finally:
        parar.set()
        thread.join(timeout=10)
    assert not thread.is_alive()


def _processador(
    tmp_path: Path,
    armazenamento: ArmazenamentoEmMemoria,
    extrator: ExtratorFalso | ExtratorFfmpeg,
    publicador: PublicadorEmMemoria,
) -> ProcessarVideo:
    return ProcessarVideo(
        armazenamento=armazenamento,
        extrator=extrator,
        publicador=publicador,
        limites=LimitesDoVideo(),
        diretorio_temporario=str(tmp_path),
    )


def _campos(registro_dict: dict[str, object]) -> tuple[object, object, object]:
    return registro_dict["video_id"], registro_dict["user_id"], registro_dict["event_id"]


def _ids_da_mensagem(corpo: str) -> tuple[str, str, str]:
    dados = json.loads(corpo)
    return dados["videoId"], dados["userId"], dados["eventId"]


@pytest.mark.skipif(sys.platform == "win32", reason="o falso ffmpeg é um script /bin/sh")
def test_warning_do_adapter_dentro_do_job_sai_com_os_campos_de_correlacao(
    tmp_path: Path, saida_de_logs: SaidaDeLogs
) -> None:
    # Um "ffmpeg" que falha com stderr: o ffprobe (o primeiro comando) loga o warning no adapter.
    falso = tmp_path / "ffmpeg-falso"
    falso.write_text(
        "#!/bin/sh\n"
        f'exec "{sys.executable}" -c "import sys; sys.stderr.write(\'moov atom not found\');'
        ' sys.exit(1)"\n',
        encoding="utf-8",
    )
    falso.chmod(0o755)
    video_id = str(uuid.uuid4())
    corpo = solicitacao_json(video_id)
    _, _, event_id = _ids_da_mensagem(corpo)
    fila, publicador = FilaEmMemoria(), PublicadorEmMemoria()
    message_id = fila.enviar(corpo)
    armazenamento = ArmazenamentoEmMemoria({f"videos/{USER_ID}/{video_id}/video.mp4": b"video"})
    extrator = ExtratorFfmpeg(timeout_s=10, ffmpeg=str(falso), ffprobe=str(falso))

    _consumir_ate_apagar(
        fila, message_id, _processador(tmp_path, armazenamento, extrator, publicador), publicador
    )

    [aviso] = [
        r
        for r in saida_de_logs.registros.registros
        if r.name == "video_worker.adapters.ffmpeg" and r.levelname == "WARNING"
    ]
    dados = vars(aviso)
    assert (dados["video_id"], dados["user_id"], dados["event_id"]) == (
        video_id,
        USER_ID,
        event_id,
    )
    assert dados["stderr"] == "moov atom not found"
    # O erro é permanente: o job publica VideoFalhou e a mensagem é apagada.
    assert publicador.eventos[0].payload["codigo"] == "VIDEO_INVALIDO"


def test_fluxos_representativos_nao_vazam_segredo_para_o_log(
    tmp_path: Path, saida_de_logs: SaidaDeLogs, monkeypatch: pytest.MonkeyPatch
) -> None:
    chave_nr = "nr-license-fake-0123456789abcdef"
    monkeypatch.setenv("NEW_RELIC_LICENSE_KEY", chave_nr)

    # 1. job com sucesso
    video_ok = str(uuid.uuid4())
    corpo_ok = solicitacao_json(video_ok)
    fila_ok, pub_ok = FilaEmMemoria(), PublicadorEmMemoria()
    mid_ok = fila_ok.enviar(corpo_ok)
    armaz_ok = ArmazenamentoEmMemoria({f"videos/{USER_ID}/{video_ok}/video.mp4": b"video"})
    _consumir_ate_apagar(
        fila_ok,
        mid_ok,
        _processador(tmp_path, armaz_ok, ExtratorFalso(duracao_s=10, frames=3), pub_ok),
        pub_ok,
    )
    assert pub_ok.eventos[0].event_type is TipoEvento.VIDEO_PROCESSADO

    # 2. job com erro permanente (nenhum frame: SEM_FRAMES)
    video_falha = str(uuid.uuid4())
    corpo_falha = solicitacao_json(video_falha)
    fila_falha, pub_falha = FilaEmMemoria(), PublicadorEmMemoria()
    mid_falha = fila_falha.enviar(corpo_falha)
    armaz_falha = ArmazenamentoEmMemoria({f"videos/{USER_ID}/{video_falha}/video.mp4": b"video"})
    _consumir_ate_apagar(
        fila_falha,
        mid_falha,
        _processador(tmp_path, armaz_falha, ExtratorFalso(duracao_s=10, frames=0), pub_falha),
        pub_falha,
    )
    assert pub_falha.eventos[0].payload["codigo"] == "SEM_FRAMES"

    # 3. mensagem que chega à DLQ (tentativas esgotadas)
    video_dlq = str(uuid.uuid4())
    dlq, pub_dlq = FilaEmMemoria(), PublicadorEmMemoria()
    dlq.enviar(solicitacao_json(video_dlq))
    [mensagem_dlq] = dlq.receber(1, 0)
    TratadorDaDlq(dlq, pub_dlq, ArmazenamentoEmMemoria()).tratar(mensagem_dlq)
    assert pub_dlq.eventos[0].payload["codigo"] == "TENTATIVAS_ESGOTADAS"

    texto = saida_de_logs.texto.getvalue()
    assert texto.strip(), "nenhum log foi emitido"
    for proibido in PROIBIDOS_NO_LOG:
        assert proibido not in texto, f"vazou {proibido!r} no log"
    assert JWT.search(texto) is None, "vazou um JWT no log"
    assert chave_nr not in texto, "vazou NEW_RELIC_LICENSE_KEY no log"


def test_logs_do_job_e_da_dlq_levam_video_user_e_event_id(
    tmp_path: Path, saida_de_logs: SaidaDeLogs
) -> None:
    video_id = str(uuid.uuid4())
    corpo = solicitacao_json(video_id)
    _, _, event_id = _ids_da_mensagem(corpo)
    fila, publicador = FilaEmMemoria(), PublicadorEmMemoria()
    message_id = fila.enviar(corpo)
    armazenamento = ArmazenamentoEmMemoria({f"videos/{USER_ID}/{video_id}/video.mp4": b"video"})

    _consumir_ate_apagar(
        fila,
        message_id,
        _processador(tmp_path, armazenamento, ExtratorFalso(duracao_s=10, frames=3), publicador),
        publicador,
    )

    mensagens_do_job = {"job aceito", "vídeo baixado", "zip enviado", "job concluído"}
    registros = [r for r in saida_de_logs.registros.registros if r.getMessage() in mensagens_do_job]
    assert {r.getMessage() for r in registros} == mensagens_do_job
    for registro in registros:
        assert _campos(vars(registro)) == (video_id, USER_ID, event_id), registro.getMessage()

    # A DLQ usa o mesmo contexto.
    dlq, pub_dlq = FilaEmMemoria(), PublicadorEmMemoria()
    dlq.enviar(corpo)
    [mensagem] = dlq.receber(1, 0)
    TratadorDaDlq(dlq, pub_dlq, ArmazenamentoEmMemoria()).tratar(mensagem)
    [aviso_dlq] = [
        r
        for r in saida_de_logs.registros.registros
        if r.getMessage() == "tentativas esgotadas; VideoFalhou publicado"
    ]
    assert _campos(vars(aviso_dlq)) == (video_id, USER_ID, event_id)


def test_heartbeat_roda_com_os_campos_de_correlacao_do_job() -> None:
    vistos: list[dict[str, str]] = []

    class FilaQueAnota(FilaEmMemoria):
        def alterar_visibilidade(self, mensagem: Mensagem, segundos: int) -> None:
            vistos.append(dict(campos_de_correlacao()))
            super().alterar_visibilidade(mensagem, segundos)

    fila = FilaQueAnota()
    fila.enviar(solicitacao_json(str(uuid.uuid4())))
    [mensagem] = fila.receber(1, 0)
    opcoes = replace(OPCOES, intervalo_heartbeat_s=0.01)

    with (
        correlacao(video_id="v-1", user_id="u-1", event_id="e-1"),
        Heartbeat(fila, mensagem, opcoes, {}, threading.Event()),
    ):
        _esperar(lambda: bool(vistos))

    assert vistos[0] == {"video_id": "v-1", "user_id": "u-1", "event_id": "e-1"}
