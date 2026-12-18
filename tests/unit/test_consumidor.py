import logging
import subprocess
import sys
import textwrap
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest

from tests.fakes import FilaEmMemoria, ProcessadorLento, PublicadorEmMemoria
from tests.mensagens import solicitacao_json
from video_worker.application.consumidor import ConsumidorDeJobs, OpcoesDoConsumidor
from video_worker.application.portas import Mensagem
from video_worker.domain.eventos import TipoEvento


def esperar(condicao: Callable[[], bool], timeout: float = 5.0) -> None:
    limite = time.monotonic() + timeout
    while not condicao():
        if time.monotonic() > limite:
            raise AssertionError("condição não atingida no tempo")
        time.sleep(0.01)


@contextmanager
def rodando(consumidor: ConsumidorDeJobs) -> Iterator[threading.Event]:
    parar = threading.Event()
    thread = threading.Thread(target=consumidor.executar, args=(parar,))
    thread.start()
    try:
        yield parar
    finally:
        parar.set()
        thread.join(timeout=10)
        assert not thread.is_alive(), "o consumidor não encerrou"


def opcoes(
    *,
    concorrencia: int = 2,
    visibilidade_s: int = 30,
    intervalo_heartbeat_s: float = 10,
    prazo_desligamento_s: float = 2,
    publicar_iniciado: bool = False,
) -> OpcoesDoConsumidor:
    return OpcoesDoConsumidor(
        concorrencia=concorrencia,
        visibilidade_s=visibilidade_s,
        intervalo_heartbeat_s=intervalo_heartbeat_s,
        espera_long_polling_s=0,
        prazo_desligamento_s=prazo_desligamento_s,
        publicar_iniciado=publicar_iniciado,
    )


def test_com_n_2_e_5_mensagens_nunca_ha_mais_de_2_jobs_simultaneos() -> None:
    fila = FilaEmMemoria()
    ids = [fila.enviar(solicitacao_json()) for _ in range(5)]
    processador = ProcessadorLento(duracao_s=0.15)
    consumidor = ConsumidorDeJobs(fila, PublicadorEmMemoria(), processador, opcoes(concorrencia=2))

    with rodando(consumidor):
        esperar(lambda: all(fila.apagada(i) for i in ids))

    assert len(processador.processados) == 5
    assert processador.maximo_simultaneos == 2
    # Nunca pede ao SQS mais mensagens do que as vagas livres.
    assert max(fila.pedidos_de_recebimento) <= 2


def test_pede_no_maximo_10_mensagens_por_vez() -> None:
    fila = FilaEmMemoria()
    consumidor = ConsumidorDeJobs(
        fila, PublicadorEmMemoria(), ProcessadorLento(), opcoes(concorrencia=50)
    )

    with rodando(consumidor):
        esperar(lambda: len(fila.pedidos_de_recebimento) > 0)

    assert fila.pedidos_de_recebimento[0] == 10


def test_job_mais_longo_que_a_visibilidade_inicial_nao_vai_para_outro_consumidor() -> None:
    fila = FilaEmMemoria(visibilidade_padrao_s=0.3)
    message_id = fila.enviar(solicitacao_json())
    processador = ProcessadorLento(duracao_s=1.0)
    config = opcoes(concorrencia=1, visibilidade_s=1, intervalo_heartbeat_s=0.1)
    pod_a = ConsumidorDeJobs(fila, PublicadorEmMemoria(), processador, config)
    pod_b = ConsumidorDeJobs(fila, PublicadorEmMemoria(), processador, config)

    with rodando(pod_a), rodando(pod_b):
        esperar(lambda: fila.apagada(message_id))

    assert fila.recebimentos(message_id) == 1
    assert len(processador.processados) == 1


def test_sem_heartbeat_o_mesmo_job_seria_entregue_de_novo() -> None:
    """Controle do teste anterior: sem a extensão da visibilidade, há duplicata."""
    fila = FilaEmMemoria(visibilidade_padrao_s=0.3)
    message_id = fila.enviar(solicitacao_json())
    processador = ProcessadorLento(duracao_s=1.0)
    config = opcoes(concorrencia=1, visibilidade_s=1, intervalo_heartbeat_s=60)
    pod_a = ConsumidorDeJobs(fila, PublicadorEmMemoria(), processador, config)
    pod_b = ConsumidorDeJobs(fila, PublicadorEmMemoria(), processador, config)

    with rodando(pod_a), rodando(pod_b):
        esperar(lambda: fila.recebimentos(message_id) >= 2)


def test_sigterm_no_meio_do_job_nao_apaga_e_a_mensagem_volta_na_hora() -> None:
    # Visibilidade longa: só a devolução explícita faz a mensagem reaparecer logo.
    fila = FilaEmMemoria(visibilidade_padrao_s=60)
    message_id = fila.enviar(solicitacao_json())
    processador = ProcessadorLento(duracao_s=30)
    config = opcoes(concorrencia=1, visibilidade_s=60, prazo_desligamento_s=0.2)
    consumidor = ConsumidorDeJobs(fila, PublicadorEmMemoria(), processador, config)

    with rodando(consumidor):
        assert processador.iniciados.wait(5)
    # Saiu do bloco: SIGTERM, prazo esgotado e job cancelado.

    assert processador.processados == []
    assert not fila.apagada(message_id)
    assert fila.visivel(message_id)


def test_erro_comum_depois_do_cancelamento_devolve_a_mensagem_na_hora(
    caplog: pytest.LogCaptureFixture,
) -> None:
    fila = FilaEmMemoria(visibilidade_padrao_s=60)
    message_id = fila.enviar(solicitacao_json())
    iniciado = threading.Event()

    class ProcessadorQueFalhaAoSerCancelado:
        def processar(
            self, _solicitacao: object, cancelar: threading.Event, _tentativa: int
        ) -> None:
            iniciado.set()
            assert cancelar.wait(10)
            raise RuntimeError("upload interrompido")  # não é JobCancelado

    config = opcoes(concorrencia=1, visibilidade_s=60, prazo_desligamento_s=0.1)
    consumidor = ConsumidorDeJobs(
        fila, PublicadorEmMemoria(), ProcessadorQueFalhaAoSerCancelado(), config
    )

    with rodando(consumidor):
        assert iniciado.wait(5)

    assert "upload interrompido" in caplog.text
    assert not fila.apagada(message_id)
    assert fila.visivel(message_id)


def test_prazo_de_desligamento_conta_a_partir_do_sinal(monkeypatch: pytest.MonkeyPatch) -> None:
    """SIGTERM no meio de um long polling não pode somar a espera do polling ao prazo."""
    fila = FilaEmMemoria()
    fila.enviar(solicitacao_json())
    parar = threading.Event()
    processador = ProcessadorLento(duracao_s=30)
    receber_original = fila.receber
    momento_do_sinal: list[float] = []

    def long_polling(maximo: int, espera_s: int) -> list[Mensagem]:
        mensagens = receber_original(maximo, espera_s)
        if not mensagens and not momento_do_sinal:
            momento_do_sinal.append(time.monotonic())
            parar.set()
            time.sleep(3.0)  # o sinal chegou no meio da espera do ReceiveMessage
        return mensagens

    monkeypatch.setattr(fila, "receber", long_polling)
    config = opcoes(concorrencia=2, prazo_desligamento_s=1.0)
    consumidor = ConsumidorDeJobs(fila, PublicadorEmMemoria(), processador, config)

    consumidor.executar(parar)

    # Do sinal até sair: o polling (3 s) já passou do prazo (1 s), então não espera mais.
    # Sem contar do sinal seriam 3 s + 1 s; a folga evita intermitência no CI.
    assert time.monotonic() - momento_do_sinal[0] < 3.8


def test_job_que_ignora_o_cancelamento_nao_trava_o_desligamento(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("video_worker.application.consumidor.ESPERA_APOS_CANCELAR_S", 0.2)
    fila = FilaEmMemoria()
    video_id = str(uuid.uuid4())
    message_id = fila.enviar(solicitacao_json(video_id))
    liberar = threading.Event()
    iniciado = threading.Event()

    class ProcessadorTeimoso:
        def processar(
            self, _solicitacao: object, _cancelar: threading.Event, _tentativa: int = 1
        ) -> None:
            iniciado.set()
            liberar.wait(10)  # simula um upload ao S3 que não olha o cancelamento

    consumidor = ConsumidorDeJobs(
        fila, PublicadorEmMemoria(), ProcessadorTeimoso(), opcoes(prazo_desligamento_s=0.1)
    )
    try:
        inicio = time.monotonic()
        with rodando(consumidor):
            assert iniciado.wait(5)
        # Sem o abandono, o consumidor esperaria o job (10 s).
        assert time.monotonic() - inicio < 6
        assert "jobs não terminaram após o cancelamento" in caplog.text
        (registro,) = [r for r in caplog.records if "jobs não terminaram" in r.getMessage()]
        assert registro.__dict__["mensagens"] == [{"message_id": message_id, "video_id": video_id}]
        assert not fila.apagada(message_id)
        # Devolvida na hora: a visibilidade padrão da fila (30 s) ainda não expirou.
        assert fila.visivel(message_id)
    finally:
        liberar.set()


def test_erro_inesperado_no_job_e_registrado_com_os_ids(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class Inesperado(BaseException):
        """Escapa do `except Exception` do job, como um erro que ninguém previu."""

    fila = FilaEmMemoria()
    video_id = str(uuid.uuid4())
    message_id = fila.enviar(solicitacao_json(video_id))

    class ProcessadorQueExplode:
        def processar(
            self, _solicitacao: object, _cancelar: threading.Event, _tentativa: int
        ) -> None:
            raise Inesperado

    consumidor = ConsumidorDeJobs(fila, PublicadorEmMemoria(), ProcessadorQueExplode(), opcoes())
    with rodando(consumidor):
        esperar(lambda: "erro inesperado no job" in caplog.text)

    (registro,) = [r for r in caplog.records if r.getMessage() == "erro inesperado no job"]
    assert registro.__dict__["message_id"] == message_id
    assert registro.__dict__["video_id"] == video_id
    assert not fila.apagada(message_id)


def test_sigterm_espera_o_job_que_termina_dentro_do_prazo() -> None:
    fila = FilaEmMemoria()
    message_id = fila.enviar(solicitacao_json())
    processador = ProcessadorLento(duracao_s=0.3)
    consumidor = ConsumidorDeJobs(
        fila, PublicadorEmMemoria(), processador, opcoes(prazo_desligamento_s=5)
    )

    with rodando(consumidor):
        assert processador.iniciados.wait(5)

    assert fila.apagada(message_id)
    assert len(processador.processados) == 1


def test_mensagem_recebida_depois_do_sigterm_volta_para_a_fila_na_hora(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fila = FilaEmMemoria(visibilidade_padrao_s=60)
    message_id = fila.enviar(solicitacao_json())
    parar = threading.Event()
    receber_original = fila.receber

    def receber_e_receber_sigterm(maximo: int, espera_s: int) -> list[Mensagem]:
        mensagens = receber_original(maximo, espera_s)
        parar.set()
        return mensagens

    monkeypatch.setattr(fila, "receber", receber_e_receber_sigterm)
    processador = ProcessadorLento()
    ConsumidorDeJobs(fila, PublicadorEmMemoria(), processador, opcoes()).executar(parar)

    assert processador.processados == []
    assert fila.visivel(message_id)


def test_publica_processamento_iniciado_com_a_tentativa() -> None:
    fila = FilaEmMemoria()
    message_id = fila.enviar(solicitacao_json())
    publicador = PublicadorEmMemoria()
    consumidor = ConsumidorDeJobs(
        fila, publicador, ProcessadorLento(duracao_s=0), opcoes(publicar_iniciado=True)
    )

    with rodando(consumidor):
        esperar(lambda: fila.apagada(message_id))

    assert [e.event_type for e in publicador.eventos] == [TipoEvento.VIDEO_PROCESSAMENTO_INICIADO]
    assert publicador.eventos[0].payload == {"tentativa": 1}


def test_falha_ao_publicar_iniciado_nao_impede_o_job(caplog: pytest.LogCaptureFixture) -> None:
    fila = FilaEmMemoria()
    message_id = fila.enviar(solicitacao_json())
    processador = ProcessadorLento(duracao_s=0)
    consumidor = ConsumidorDeJobs(
        fila, PublicadorEmMemoria(falhar=True), processador, opcoes(publicar_iniciado=True)
    )

    with rodando(consumidor):
        esperar(lambda: fila.apagada(message_id))

    assert len(processador.processados) == 1
    assert "falha ao publicar VideoProcessamentoIniciado" in caplog.text


def test_publicacao_do_iniciado_pode_ser_desligada() -> None:
    fila = FilaEmMemoria()
    message_id = fila.enviar(solicitacao_json())
    publicador = PublicadorEmMemoria()
    consumidor = ConsumidorDeJobs(
        fila, publicador, ProcessadorLento(duracao_s=0), opcoes(publicar_iniciado=False)
    )

    with rodando(consumidor):
        esperar(lambda: fila.apagada(message_id))

    assert publicador.eventos == []


def test_mensagem_fora_do_contrato_nao_e_processada_nem_apagada(
    caplog: pytest.LogCaptureFixture,
) -> None:
    fila = FilaEmMemoria(visibilidade_padrao_s=60)
    message_id = fila.enviar("lixo")
    processador = ProcessadorLento()
    consumidor = ConsumidorDeJobs(fila, PublicadorEmMemoria(), processador, opcoes())

    with rodando(consumidor):
        esperar(lambda: fila.recebimentos(message_id) == 1)
        esperar(lambda: "mensagem fora do contrato" in caplog.text)

    assert processador.processados == []
    assert not fila.apagada(message_id)


def test_falha_no_processamento_deixa_a_mensagem_na_fila(caplog: pytest.LogCaptureFixture) -> None:
    fila = FilaEmMemoria(visibilidade_padrao_s=60)
    message_id = fila.enviar(solicitacao_json())
    consumidor = ConsumidorDeJobs(
        fila, PublicadorEmMemoria(), ProcessadorLento(duracao_s=0, falhar=True), opcoes()
    )

    with rodando(consumidor):
        esperar(lambda: "job falhou" in caplog.text)

    assert not fila.apagada(message_id)


def test_erro_ao_receber_e_registrado_e_o_loop_continua(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("video_worker.application.consumidor.ESPERA_APOS_ERRO_S", 0.01)
    fila = FilaEmMemoria()
    message_id = fila.enviar(solicitacao_json())
    receber_original = fila.receber
    chamadas = {"n": 0}

    def receber_instavel(maximo: int, espera_s: int) -> list[Mensagem]:
        chamadas["n"] += 1
        if chamadas["n"] == 1:
            raise ConnectionError("SQS fora")
        return receber_original(maximo, espera_s)

    monkeypatch.setattr(fila, "receber", receber_instavel)
    consumidor = ConsumidorDeJobs(
        fila, PublicadorEmMemoria(), ProcessadorLento(duracao_s=0), opcoes()
    )

    with rodando(consumidor):
        esperar(lambda: fila.apagada(message_id))

    assert "falha ao receber mensagens" in caplog.text


def test_falhas_no_heartbeat_e_ao_apagar_sao_registradas(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    fila = FilaEmMemoria()
    message_id = fila.enviar(solicitacao_json())

    def falhar(*_: object) -> None:
        raise ConnectionError("SQS fora")

    monkeypatch.setattr(fila, "alterar_visibilidade", falhar)
    monkeypatch.setattr(fila, "apagar", falhar)
    processador = ProcessadorLento(duracao_s=0.2)
    consumidor = ConsumidorDeJobs(
        fila, PublicadorEmMemoria(), processador, opcoes(intervalo_heartbeat_s=0.05)
    )

    with rodando(consumidor):
        esperar(lambda: "falha ao apagar a mensagem" in caplog.text)

    [renovacao, *_] = [
        r for r in caplog.records if r.getMessage() == "falha ao renovar a visibilidade"
    ]
    # Todo log de job leva o video_id, inclusive o do heartbeat.
    assert getattr(renovacao, "video_id", None)
    assert getattr(renovacao, "message_id", None) == message_id
    assert len(processador.processados) >= 1
    assert fila.recebimentos(message_id) >= 1


def test_registra_cada_job_como_tarefa_com_o_video_id() -> None:
    fila = FilaEmMemoria()
    message_id = fila.enviar(solicitacao_json())
    tarefas: list[tuple[str, dict[str, str]]] = []

    @contextmanager
    def tarefa(nome: str, atributos: dict[str, str]) -> Iterator[None]:
        tarefas.append((nome, atributos))
        yield

    consumidor = ConsumidorDeJobs(
        fila, PublicadorEmMemoria(), ProcessadorLento(duracao_s=0), opcoes(), tarefa=tarefa
    )

    with rodando(consumidor):
        esperar(lambda: fila.apagada(message_id))

    assert tarefas[0][0] == "processar_video"
    assert "video_id" in tarefas[0][1]


class FilaQueRegistra(FilaEmMemoria):
    """Registra a ordem das chamadas que mexem numa mensagem."""

    def __init__(self) -> None:
        super().__init__()
        self.chamadas: list[str] = []

    def apagar(self, mensagem: Mensagem) -> None:
        self.chamadas.append("apagar")
        super().apagar(mensagem)

    def alterar_visibilidade(self, mensagem: Mensagem, segundos: int) -> None:
        self.chamadas.append(f"visibilidade={segundos}")
        super().alterar_visibilidade(mensagem, segundos)


def test_heartbeat_para_antes_de_apagar_a_mensagem() -> None:
    fila = FilaQueRegistra()
    message_id = fila.enviar(solicitacao_json())
    consumidor = ConsumidorDeJobs(
        fila,
        PublicadorEmMemoria(),
        ProcessadorLento(duracao_s=0.2),
        opcoes(visibilidade_s=30, intervalo_heartbeat_s=0.01),
    )

    with rodando(consumidor):
        esperar(lambda: fila.apagada(message_id))
        time.sleep(0.1)  # tempo para um heartbeat atrasado aparecer, se houvesse

    assert "visibilidade=30" in fila.chamadas
    assert fila.chamadas[-1] == "apagar"


def test_falha_ao_devolver_e_registrada_com_o_video_id(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    fila = FilaEmMemoria(visibilidade_padrao_s=60)
    message_id = fila.enviar(solicitacao_json())
    processador = ProcessadorLento(duracao_s=30)
    alterar_original = fila.alterar_visibilidade

    def falhar_na_devolucao(mensagem: Mensagem, segundos: int) -> None:
        if segundos == 0:
            raise ConnectionError("SQS fora")
        alterar_original(mensagem, segundos)

    monkeypatch.setattr(fila, "alterar_visibilidade", falhar_na_devolucao)
    consumidor = ConsumidorDeJobs(
        fila, PublicadorEmMemoria(), processador, opcoes(prazo_desligamento_s=0.2)
    )

    with caplog.at_level(logging.WARNING), rodando(consumidor):
        assert processador.iniciados.wait(5)

    [registro] = [r for r in caplog.records if r.getMessage().startswith("falha ao devolver")]
    assert getattr(registro, "video_id", None)
    assert not fila.apagada(message_id)
    # Sem a devolução, a mensagem só volta quando a visibilidade expirar.
    assert not fila.visivel(message_id)


_SCRIPT_JOB_TEIMOSO = textwrap.dedent(
    """
    import threading, time
    from tests.fakes import FilaEmMemoria, PublicadorEmMemoria
    from tests.mensagens import solicitacao_json
    from video_worker.application import consumidor as modulo
    from video_worker.application.consumidor import ConsumidorDeJobs, OpcoesDoConsumidor

    modulo.ESPERA_APOS_CANCELAR_S = 0.2
    fila = FilaEmMemoria(visibilidade_padrao_s=60)
    message_id = fila.enviar(solicitacao_json())
    iniciado = threading.Event()

    class ProcessadorTeimoso:
        def processar(self, *_args):
            iniciado.set()
            time.sleep(60)  # ignora o cancelamento

    parar = threading.Event()
    consumidor = ConsumidorDeJobs(
        fila,
        PublicadorEmMemoria(),
        ProcessadorTeimoso(),
        OpcoesDoConsumidor(concorrencia=1, espera_long_polling_s=0, prazo_desligamento_s=0.1),
    )
    threading.Thread(target=lambda: (iniciado.wait(10), parar.set()), daemon=True).start()
    consumidor.executar(parar)
    print("visivel" if fila.visivel(message_id) else "invisivel", flush=True)
    """
)


def test_processo_sai_mesmo_com_job_que_ignora_o_cancelamento() -> None:
    """O processo inteiro sai: as threads de job não seguram o interpretador."""
    raiz = Path(__file__).resolve().parents[2]
    inicio = time.monotonic()

    saida = subprocess.run(
        [sys.executable, "-c", _SCRIPT_JOB_TEIMOSO],
        cwd=raiz,
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    )

    # Com ThreadPoolExecutor, o interpretador esperaria o job de 60 s.
    assert time.monotonic() - inicio < 20
    assert saida.stdout.strip() == "visivel"
