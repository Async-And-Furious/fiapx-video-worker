import io
import json
import logging

from video_worker.adapters.logs import configurar_logs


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
