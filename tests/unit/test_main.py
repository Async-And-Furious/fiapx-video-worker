import json
import signal
import threading
import time
from collections.abc import Iterator
from typing import TYPE_CHECKING, Any

import boto3
import pytest
from moto import mock_aws

from tests.mensagens import solicitacao_json
from video_worker import main as modulo_main
from video_worker.adapters.sqs import FilaSqs
from video_worker.configuracao import Configuracao

if TYPE_CHECKING:
    from mypy_boto3_sqs import SQSClient


@pytest.fixture(autouse=True)
def restaurar_sinais() -> Iterator[None]:
    originais = {s: signal.getsignal(s) for s in (signal.SIGTERM, signal.SIGINT)}
    yield
    for numero, tratador in originais.items():
        signal.signal(numero, tratador)


def test_configuracao_invalida_encerra_com_codigo_2(capsys: pytest.CaptureFixture[str]) -> None:
    codigo = modulo_main.main(env={}, parar=threading.Event())

    assert codigo == modulo_main.SAIDA_CONFIGURACAO_INVALIDA
    log = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert log["message"] == "configuração inválida"
    assert "FILA_JOBS_URL" in log["erro"]


def test_sobe_executa_o_consumo_e_encerra_limpo(
    ambiente: dict[str, str], capsys: pytest.CaptureFixture[str]
) -> None:
    recebido: list[Configuracao] = []

    def executar(config: Configuracao, parar: threading.Event) -> None:
        recebido.append(config)
        assert not parar.is_set()

    codigo = modulo_main.main(env=ambiente, parar=threading.Event(), executar=executar)

    assert codigo == modulo_main.SAIDA_OK
    assert recebido[0].concorrencia == 2
    mensagens = [json.loads(linha)["message"] for linha in capsys.readouterr().out.splitlines()]
    assert "worker iniciado" in mensagens
    assert mensagens[-1] == "worker encerrado"


def test_encerra_o_new_relic_mesmo_se_o_consumo_falhar(
    ambiente: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    encerrado = threading.Event()
    monkeypatch.setattr(modulo_main, "encerrar_new_relic", encerrado.set)

    def explodir(_config: Configuracao, _parar: threading.Event) -> None:
        raise RuntimeError("falha")

    with pytest.raises(RuntimeError):
        modulo_main.main(env=ambiente, parar=threading.Event(), executar=explodir)

    assert encerrado.is_set()


@pytest.mark.integracao
def test_montar_e_consumir_liga_o_sqs_ao_consumidor(
    ambiente: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    for nome, valor in {"AWS_ACCESS_KEY_ID": "t", "AWS_SECRET_ACCESS_KEY": "t"}.items():
        monkeypatch.setenv(nome, valor)
    with mock_aws():
        sqs = boto3.client("sqs", region_name="us-east-2")
        jobs = sqs.create_queue(QueueName="jobs")["QueueUrl"]
        resultados = sqs.create_queue(QueueName="results")["QueueUrl"]
        sqs.send_message(QueueUrl=jobs, MessageBody=solicitacao_json())
        ambiente |= {
            "FILA_JOBS_URL": jobs,
            "FILA_RESULTADOS_URL": resultados,
            "ESPERA_LONG_POLLING_SEGUNDOS": "0",
            "PUBLICAR_PROCESSAMENTO_INICIADO": "true",
        }
        config = Configuracao.do_ambiente(ambiente)
        parar = threading.Event()
        thread = threading.Thread(target=modulo_main.montar_e_consumir, args=(config, parar))
        thread.start()
        # O processador provisório falha de propósito: o iniciado sai e a mensagem fica.
        recebidas: list[Any] = []
        for _ in range(50):
            recebidas = sqs.receive_message(QueueUrl=resultados, WaitTimeSeconds=0).get(
                "Messages", []
            )
            if recebidas:
                break
            threading.Event().wait(0.1)
        parar.set()
        thread.join(timeout=10)

    assert recebidas
    assert json.loads(str(recebidas[0]["Body"]))["eventType"] == "VideoProcessamentoIniciado"


@pytest.mark.parametrize(("valor", "sobe"), [("false", False), ("true", True)])
def test_consumir_dlq_liga_ou_desliga_o_tratador_da_dlq(
    ambiente: dict[str, str], monkeypatch: pytest.MonkeyPatch, valor: str, sobe: bool
) -> None:
    for nome, credencial in {"AWS_ACCESS_KEY_ID": "t", "AWS_SECRET_ACCESS_KEY": "t"}.items():
        monkeypatch.setenv(nome, credencial)
    criados: list[object] = []

    class TratadorFalso:
        def __init__(self, *args: object) -> None:
            criados.append(args)

        def executar(self, parar: threading.Event) -> None:
            parar.wait(5)

    monkeypatch.setattr(modulo_main, "TratadorDaDlq", TratadorFalso)
    ambiente |= {"CONSUMIR_DLQ": valor}
    parar = threading.Event()
    parar.set()  # o consumidor sai na hora; só interessa o que foi montado

    with mock_aws():
        modulo_main.montar_e_consumir(Configuracao.do_ambiente(ambiente), parar)

    assert bool(criados) is sobe


def test_dlq_usa_a_visibilidade_configurada_e_nao_segura_o_desligamento(
    ambiente: dict[str, str], monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    for nome, credencial in {"AWS_ACCESS_KEY_ID": "t", "AWS_SECRET_ACCESS_KEY": "t"}.items():
        monkeypatch.setenv(nome, credencial)
    monkeypatch.setattr(modulo_main, "ESPERA_MINIMA_DLQ_S", 0.1)
    monkeypatch.setattr("video_worker.application.consumidor.ESPERA_APOS_CANCELAR_S", 0.0)
    visibilidades: dict[str, int | None] = {}
    liberar = threading.Event()

    class FilaEspia(FilaSqs):
        def __init__(self, cliente: SQSClient, url: str, visibilidade_s: int | None = None) -> None:
            super().__init__(cliente, url, visibilidade_s)
            visibilidades[url] = visibilidade_s

    class TratadorPreso:
        def __init__(self, *_args: object) -> None: ...

        def executar(self, _parar: threading.Event) -> None:
            liberar.wait(30)  # simula uma chamada do boto3 que não volta

    monkeypatch.setattr(modulo_main, "FilaSqs", FilaEspia)
    monkeypatch.setattr(modulo_main, "TratadorDaDlq", TratadorPreso)
    ambiente |= {"CONSUMIR_DLQ": "true", "PRAZO_DESLIGAMENTO_SEGUNDOS": "1"}
    config = Configuracao.do_ambiente(ambiente)
    parar = threading.Event()
    parar.set()

    try:
        inicio = time.monotonic()
        with mock_aws():
            modulo_main.montar_e_consumir(config, parar)
        assert time.monotonic() - inicio < 10
    finally:
        liberar.set()

    assert visibilidades[config.fila_jobs_dlq_url] == config.visibilidade_s
    assert "tratador da DLQ não terminou no prazo" in caplog.text
