import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager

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


def opcoes(**valores: object) -> OpcoesDoConsumidor:
    padrao: dict[str, object] = {
        "concorrencia": 2,
        "visibilidade_s": 30,
        "intervalo_heartbeat_s": 10,
        "espera_long_polling_s": 0,
        "prazo_desligamento_s": 2,
    }
    return OpcoesDoConsumidor(**(padrao | valores))  # type: ignore[arg-type]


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


def test_prazo_de_desligamento_conta_a_partir_do_sinal() -> None:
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
            time.sleep(1.0)  # o sinal chegou no meio da espera do ReceiveMessage
        return mensagens

    fila.receber = long_polling  # type: ignore[method-assign]
    config = opcoes(concorrencia=2, prazo_desligamento_s=1.2)
    consumidor = ConsumidorDeJobs(fila, PublicadorEmMemoria(), processador, config)

    consumidor.executar(parar)

    # 1,2 s de prazo contados do sinal; sem isso seriam 1 s de polling + 1,2 s.
    assert time.monotonic() - momento_do_sinal[0] < 1.9


def test_job_que_ignora_o_cancelamento_nao_trava_o_desligamento(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("video_worker.application.consumidor.ESPERA_APOS_CANCELAR_S", 0.2)
    fila = FilaEmMemoria()
    message_id = fila.enviar(solicitacao_json())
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
        assert time.monotonic() - inicio < 3
        assert "jobs não terminaram após o cancelamento" in caplog.text
        assert not fila.apagada(message_id)
    finally:
        liberar.set()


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


def test_mensagem_recebida_depois_do_sigterm_volta_para_a_fila_na_hora() -> None:
    fila = FilaEmMemoria(visibilidade_padrao_s=60)
    message_id = fila.enviar(solicitacao_json())
    parar = threading.Event()
    receber_original = fila.receber

    def receber_e_receber_sigterm(maximo: int, espera_s: int) -> list[Mensagem]:
        mensagens = receber_original(maximo, espera_s)
        parar.set()
        return mensagens

    fila.receber = receber_e_receber_sigterm  # type: ignore[method-assign]
    processador = ProcessadorLento()
    ConsumidorDeJobs(fila, PublicadorEmMemoria(), processador, opcoes()).executar(parar)

    assert processador.processados == []
    assert fila.visivel(message_id)


def test_publica_processamento_iniciado_com_a_tentativa() -> None:
    fila = FilaEmMemoria()
    message_id = fila.enviar(solicitacao_json())
    publicador = PublicadorEmMemoria()
    consumidor = ConsumidorDeJobs(fila, publicador, ProcessadorLento(duracao_s=0), opcoes())

    with rodando(consumidor):
        esperar(lambda: fila.apagada(message_id))

    assert [e.event_type for e in publicador.eventos] == [TipoEvento.VIDEO_PROCESSAMENTO_INICIADO]
    assert publicador.eventos[0].payload == {"tentativa": 1}


def test_falha_ao_publicar_iniciado_nao_impede_o_job(caplog: pytest.LogCaptureFixture) -> None:
    fila = FilaEmMemoria()
    message_id = fila.enviar(solicitacao_json())
    processador = ProcessadorLento(duracao_s=0)
    consumidor = ConsumidorDeJobs(fila, PublicadorEmMemoria(falhar=True), processador, opcoes())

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

    fila.receber = receber_instavel  # type: ignore[method-assign]
    consumidor = ConsumidorDeJobs(
        fila, PublicadorEmMemoria(), ProcessadorLento(duracao_s=0), opcoes()
    )

    with rodando(consumidor):
        esperar(lambda: fila.apagada(message_id))

    assert "falha ao receber mensagens" in caplog.text


def test_falhas_no_heartbeat_e_ao_apagar_sao_registradas(caplog: pytest.LogCaptureFixture) -> None:
    fila = FilaEmMemoria()
    message_id = fila.enviar(solicitacao_json())

    def falhar(*_: object) -> None:
        raise ConnectionError("SQS fora")

    fila.alterar_visibilidade = falhar  # type: ignore[method-assign,assignment]
    fila.apagar = falhar  # type: ignore[method-assign,assignment]
    processador = ProcessadorLento(duracao_s=0.2)
    consumidor = ConsumidorDeJobs(
        fila, PublicadorEmMemoria(), processador, opcoes(intervalo_heartbeat_s=0.05)
    )

    with rodando(consumidor):
        esperar(lambda: "falha ao apagar a mensagem" in caplog.text)

    assert "falha ao renovar a visibilidade" in caplog.text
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
