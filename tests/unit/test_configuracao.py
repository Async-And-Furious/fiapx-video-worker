import pytest

from video_worker.configuracao import Configuracao, ErroDeConfiguracao


def test_carrega_obrigatorias_e_aplica_padroes_da_adr_0003(ambiente: dict[str, str]) -> None:
    config = Configuracao.do_ambiente(ambiente)

    assert config.fila_jobs_url.endswith("fiapx-hml-video-jobs")
    assert config.bucket == "fiapx-hml-videos"
    assert config.concorrencia == 2
    assert config.visibilidade_s == 300
    assert config.intervalo_heartbeat_s == 60
    assert config.espera_long_polling_s == 20
    assert config.prazo_desligamento_s == 90
    assert config.duracao_maxima_video_s == 900
    assert (config.largura_maxima_video, config.altura_maxima_video) == (1920, 1080)
    assert config.timeout_ffmpeg_s == 600
    assert config.nivel_log == "INFO"


def test_sobrescreve_valores_pelo_ambiente(ambiente: dict[str, str]) -> None:
    ambiente |= {"WORKER_CONCORRENCIA": "4", "LOG_LEVEL": "debug", "AWS_REGION": "sa-east-1"}

    config = Configuracao.do_ambiente(ambiente)

    assert config.concorrencia == 4
    assert config.nivel_log == "DEBUG"
    assert config.regiao_aws == "sa-east-1"


def test_lista_todas_as_obrigatorias_ausentes() -> None:
    with pytest.raises(ErroDeConfiguracao) as erro:
        Configuracao.do_ambiente({})

    for nome in ("FILA_JOBS_URL", "FILA_JOBS_DLQ_URL", "FILA_RESULTADOS_URL", "BUCKET_ARQUIVOS"):
        assert nome in str(erro.value)


@pytest.mark.parametrize(
    ("variavel", "valor", "trecho"),
    [
        ("WORKER_CONCORRENCIA", "0", "maior que zero"),
        ("WORKER_CONCORRENCIA", "dois", "número inteiro"),
        ("ESPERA_LONG_POLLING_SEGUNDOS", "21", "entre 0 e 20"),
        ("VISIBILIDADE_SEGUNDOS", "50000", "entre 1 e 43200"),
        ("PRAZO_DESLIGAMENTO_SEGUNDOS", "-1", "negativo"),
        ("ALTURA_MAXIMA_VIDEO", "0", "maior que zero"),
        ("LOG_LEVEL", "verboso", "LOG_LEVEL inválido"),
        ("INTERVALO_HEARTBEAT_SEGUNDOS", "300", "menor que VISIBILIDADE_SEGUNDOS"),
        ("PUBLICAR_PROCESSAMENTO_INICIADO", "talvez", "true ou false"),
        ("CONSUMIR_DLQ", "talvez", "true ou false"),
    ],
)
def test_rejeita_valores_invalidos(
    ambiente: dict[str, str], variavel: str, valor: str, trecho: str
) -> None:
    ambiente[variavel] = valor

    with pytest.raises(ErroDeConfiguracao, match=trecho):
        Configuracao.do_ambiente(ambiente)


def test_valor_em_branco_usa_o_padrao(ambiente: dict[str, str]) -> None:
    ambiente["WORKER_CONCORRENCIA"] = "  "

    assert Configuracao.do_ambiente(ambiente).concorrencia == 2


@pytest.mark.parametrize(("valor", "esperado"), [("false", False), ("0", False), ("TRUE", True)])
def test_publicacao_do_iniciado_e_configuravel(
    ambiente: dict[str, str], valor: str, esperado: bool
) -> None:
    ambiente["PUBLICAR_PROCESSAMENTO_INICIADO"] = valor

    assert Configuracao.do_ambiente(ambiente).publicar_processamento_iniciado is esperado


def test_consumo_da_dlq_ligado_por_padrao_e_desligavel(ambiente: dict[str, str]) -> None:
    assert Configuracao.do_ambiente(ambiente).consumir_dlq is True
    ambiente["CONSUMIR_DLQ"] = "false"
    assert Configuracao.do_ambiente(ambiente).consumir_dlq is False
