import io
import json
import logging
import threading

from tests.fakes import SaidaDeLogs
from video_worker.adapters.logs import configurar_logs
from video_worker.application.correlacao import correlacao


def test_emite_uma_linha_json_com_os_campos_extras() -> None:
    saida = io.StringIO()
    configurar_logs("INFO", saida)

    logging.getLogger("video_worker.teste").info(
        "job aceito", extra={"video_id": "v-1", "message_id": "m-1"}
    )

    linha = json.loads(saida.getvalue().strip())
    assert linha["message"] == "job aceito"
    assert linha["level"] == "INFO"
    assert linha["service"] == "video-worker"
    assert linha["video_id"] == "v-1"
    assert linha["message_id"] == "m-1"
    assert "timestamp" in linha


def test_inclui_a_excecao_e_respeita_o_nivel() -> None:
    saida = io.StringIO()
    configurar_logs("WARNING", saida)
    log = logging.getLogger("video_worker.teste")

    log.info("não aparece")
    try:
        raise RuntimeError("falhou")
    except RuntimeError:
        log.exception("erro inesperado")

    linhas = saida.getvalue().strip().splitlines()
    assert len(linhas) == 1
    assert "RuntimeError: falhou" in json.loads(linhas[0])["exception"]


def test_silencia_bibliotecas_verbosas() -> None:
    configurar_logs("DEBUG", io.StringIO())

    assert logging.getLogger("botocore").level == logging.WARNING


def test_campos_do_contexto_vao_para_o_json_e_para_o_record(saida_de_logs: SaidaDeLogs) -> None:
    with correlacao(video_id="v-1", user_id="u-1", event_id="e-1"):
        logging.getLogger("video_worker.teste").info("dentro do job")

    [registro] = saida_de_logs.registros.registros
    assert vars(registro)["video_id"] == "v-1"
    assert vars(registro)["user_id"] == "u-1"
    assert vars(registro)["event_id"] == "e-1"
    linha = json.loads(saida_de_logs.texto.getvalue().strip())
    assert (linha["video_id"], linha["user_id"], linha["event_id"]) == ("v-1", "u-1", "e-1")


def test_extra_explicito_vence_o_contexto(saida_de_logs: SaidaDeLogs) -> None:
    with correlacao(video_id="do-contexto", user_id="u-1", event_id="e-1"):
        logging.getLogger("video_worker.teste").info("com extra", extra={"video_id": "do-extra"})

    [registro] = saida_de_logs.registros.registros
    assert vars(registro)["video_id"] == "do-extra"
    linha = json.loads(saida_de_logs.texto.getvalue().strip())
    assert linha["video_id"] == "do-extra"
    assert linha["user_id"] == "u-1"


def test_campos_somem_ao_sair_do_contexto(saida_de_logs: SaidaDeLogs) -> None:
    with correlacao(video_id="v-1", user_id="u-1", event_id="e-1"):
        pass

    logging.getLogger("video_worker.teste").info("fora do job")

    [registro] = saida_de_logs.registros.registros
    assert "video_id" not in vars(registro)
    linha = json.loads(saida_de_logs.texto.getvalue().strip())
    assert "video_id" not in linha
    assert "user_id" not in linha


def test_jobs_em_threads_diferentes_nao_misturam_os_campos(saida_de_logs: SaidaDeLogs) -> None:
    barreira = threading.Barrier(2, timeout=5)

    def job(video_id: str) -> None:
        with correlacao(video_id=video_id, user_id="u-1", event_id="e-1"):
            # Os dois jobs estão dentro do contexto ao mesmo tempo antes de logar.
            barreira.wait()
            logging.getLogger("video_worker.teste").info(video_id)

    threads = [threading.Thread(target=job, args=(v,)) for v in ("v-a", "v-b")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)

    assert len(saida_de_logs.registros.registros) == 2
    for registro in saida_de_logs.registros.registros:
        assert vars(registro)["video_id"] == registro.getMessage()
