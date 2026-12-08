import pytest

AMBIENTE_MINIMO = {
    "FILA_JOBS_URL": "https://sqs.us-east-2.amazonaws.com/123456789012/fiapx-hml-video-jobs",
    "FILA_JOBS_DLQ_URL": "https://sqs.us-east-2.amazonaws.com/123456789012/fiapx-hml-video-jobs-dlq",
    "FILA_RESULTADOS_URL": "https://sqs.us-east-2.amazonaws.com/123456789012/fiapx-hml-video-results",
    "BUCKET_ARQUIVOS": "fiapx-hml-videos",
}


@pytest.fixture
def ambiente() -> dict[str, str]:
    return dict(AMBIENTE_MINIMO)
