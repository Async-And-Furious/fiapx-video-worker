import io
import logging
from collections.abc import Iterator

import pytest

from tests.fakes import ColetorDeLogs, SaidaDeLogs
from video_worker.adapters.logs import configurar_logs

AMBIENTE_MINIMO = {
    "FILA_JOBS_URL": "https://sqs.us-east-2.amazonaws.com/123456789012/fiapx-hml-video-jobs",
    "FILA_JOBS_DLQ_URL": "https://sqs.us-east-2.amazonaws.com/123456789012/fiapx-hml-video-jobs-dlq",
    "FILA_RESULTADOS_URL": "https://sqs.us-east-2.amazonaws.com/123456789012/fiapx-hml-video-results",
    "BUCKET_ARQUIVOS": "fiapx-hml-videos",
}


@pytest.fixture(autouse=True)
def restaurar_logger_raiz() -> Iterator[None]:
    """``configurar_logs`` troca os handlers e o nível do root: cada teste devolve como estava."""
    raiz = logging.getLogger()
    handlers, nivel = raiz.handlers[:], raiz.level
    try:
        yield
    finally:
        raiz.handlers[:] = handlers
        raiz.setLevel(nivel)


@pytest.fixture
def ambiente() -> dict[str, str]:
    return dict(AMBIENTE_MINIMO)


@pytest.fixture
def saida_de_logs() -> Iterator[SaidaDeLogs]:
    """Logs configurados como em produção (JSON), mais a lista dos records."""
    texto = io.StringIO()
    configurar_logs("INFO", texto)
    coletor = ColetorDeLogs()
    raiz = logging.getLogger()
    raiz.addHandler(coletor)
    try:
        yield SaidaDeLogs(texto, coletor)
    finally:
        raiz.removeHandler(coletor)
