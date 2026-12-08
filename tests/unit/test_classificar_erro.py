import pytest
from botocore.exceptions import ClientError, EndpointConnectionError

from video_worker.adapters.ffmpeg import ProcessoInterrompido, SemEspacoEmDisco
from video_worker.application.portas import JobCancelado
from video_worker.domain.erros import (
    MOTIVOS,
    ArquivoAusente,
    CodigoDeErro,
    SemFrames,
    TempoEsgotado,
    TipoDeErro,
    VideoInvalido,
    classificar_erro,
)


@pytest.mark.parametrize(
    ("erro", "codigo"),
    [
        (VideoInvalido("moov atom not found"), CodigoDeErro.VIDEO_INVALIDO),
        (SemFrames("0 frames"), CodigoDeErro.SEM_FRAMES),
        (ArquivoAusente("404"), CodigoDeErro.ARQUIVO_AUSENTE),
    ],
)
def test_erros_do_video_sao_permanentes_com_codigo_e_motivo(
    erro: Exception, codigo: CodigoDeErro
) -> None:
    classificacao = classificar_erro(erro)

    assert classificacao.tipo is TipoDeErro.PERMANENTE
    assert classificacao.codigo is codigo
    assert classificacao.codigo is not None
    # Motivo curto, para o usuário, sem o detalhe técnico da exceção.
    assert str(erro) not in MOTIVOS[classificacao.codigo]


@pytest.mark.parametrize(
    "erro",
    [
        ConnectionError("rede"),
        TimeoutError(),
        EndpointConnectionError(endpoint_url="https://sqs"),
        ClientError({"Error": {"Code": "SlowDown"}}, "PutObject"),
        ClientError({"Error": {"Code": "InternalError"}}, "GetObject"),
        RuntimeError("inesperado"),
        ProcessoInterrompido("ffmpeg morto pelo sinal 9"),
        SemEspacoEmDisco("ffmpeg sem espaço em disco"),
    ],
)
def test_qualquer_outro_erro_e_passageiro(erro: Exception) -> None:
    classificacao = classificar_erro(erro)

    assert classificacao.tipo is TipoDeErro.PASSAGEIRO
    assert classificacao.codigo is None


def test_desligamento_e_cancelamento() -> None:
    assert classificar_erro(JobCancelado("v")).tipo is TipoDeErro.CANCELADO


def test_timeout_do_ffmpeg_e_passageiro_na_primeira_tentativa_e_permanente_depois() -> None:
    erro = TempoEsgotado("600 s")

    assert classificar_erro(erro, tentativa=1).tipo is TipoDeErro.PASSAGEIRO
    segunda = classificar_erro(erro, tentativa=2)
    assert segunda.tipo is TipoDeErro.PERMANENTE
    assert segunda.codigo is CodigoDeErro.TEMPO_ESGOTADO
