import io
import threading
import uuid
import zipfile
from pathlib import Path

import pytest

from tests.fakes import ArmazenamentoEmMemoria, ExtratorFalso, PublicadorEmMemoria
from tests.mensagens import USER_ID, solicitacao_json
from video_worker.adapters.ffmpeg import ProcessoInterrompido, SemEspacoEmDisco
from video_worker.application.portas import JobCancelado
from video_worker.application.processar_video import ProcessarVideo
from video_worker.domain.erros import ArquivoAusente, SemFrames, TempoEsgotado, VideoInvalido
from video_worker.domain.eventos import SolicitacaoDeProcessamento, TipoEvento
from video_worker.domain.video import LimitesDoVideo


@pytest.fixture
def solicitacao() -> SolicitacaoDeProcessamento:
    return SolicitacaoDeProcessamento.do_json(solicitacao_json(str(uuid.uuid4())))


def montar(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento, extrator: ExtratorFalso
) -> tuple[ProcessarVideo, ArmazenamentoEmMemoria, PublicadorEmMemoria]:
    armazenamento = ArmazenamentoEmMemoria({solicitacao.chave_video: b"bytes do video"})
    publicador = PublicadorEmMemoria()
    caso_de_uso = ProcessarVideo(
        armazenamento,
        extrator,
        publicador,
        limites=LimitesDoVideo(),
        diretorio_temporario=str(tmp_path),
    )
    return caso_de_uso, armazenamento, publicador


def test_gera_o_zip_com_os_frames_grava_no_s3_e_publica_video_processado(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento
) -> None:
    caso_de_uso, armazenamento, publicador = montar(tmp_path, solicitacao, ExtratorFalso(frames=10))

    caso_de_uso.processar(solicitacao, threading.Event(), tentativa=1)

    chave = f"zips/{USER_ID}/{solicitacao.video_id}.zip"
    with zipfile.ZipFile(io.BytesIO(armazenamento.objetos[chave])) as arquivo_zip:
        nomes = arquivo_zip.namelist()
        assert {i.compress_type for i in arquivo_zip.infolist()} == {zipfile.ZIP_STORED}
    assert nomes == [f"frame_{i:04d}.png" for i in range(1, 11)]
    assert armazenamento.metadados_gravados[chave] == {"frames": "10"}
    [evento] = publicador.eventos
    assert evento.event_type is TipoEvento.VIDEO_PROCESSADO
    assert evento.payload == {"chaveZip": chave, "qtdFrames": 10}
    assert evento.video_id == solicitacao.video_id


def test_nao_sobra_diretorio_temporario_depois_do_sucesso(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento
) -> None:
    caso_de_uso, _, _ = montar(tmp_path, solicitacao, ExtratorFalso())

    caso_de_uso.processar(solicitacao, threading.Event(), tentativa=1)

    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    ("erro", "codigo"),
    [
        (VideoInvalido("corrompido"), "VIDEO_INVALIDO"),
        (SemFrames("nada"), "SEM_FRAMES"),
    ],
)
def test_erro_permanente_publica_video_falhou_e_nao_sobra_diretorio(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento, erro: Exception, codigo: str
) -> None:
    caso_de_uso, armazenamento, publicador = montar(tmp_path, solicitacao, ExtratorFalso(erro=erro))

    caso_de_uso.processar(
        solicitacao, threading.Event(), tentativa=1
    )  # não propaga: a mensagem é apagada

    [evento] = publicador.eventos
    assert evento.event_type is TipoEvento.VIDEO_FALHOU
    assert evento.payload["codigo"] == codigo
    assert "ffmpeg" not in evento.payload["motivo"]
    assert list(tmp_path.iterdir()) == []
    assert not any(chave.startswith("zips/") for chave in armazenamento.objetos)


def test_zero_frames_vira_video_falhou_sem_frames(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento
) -> None:
    caso_de_uso, _, publicador = montar(tmp_path, solicitacao, ExtratorFalso(frames=0))

    caso_de_uso.processar(solicitacao, threading.Event(), tentativa=1)

    assert publicador.eventos[0].payload["codigo"] == "SEM_FRAMES"
    assert list(tmp_path.iterdir()) == []


def test_video_acima_da_duracao_maxima_vira_video_invalido_sem_extrair(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento
) -> None:
    extrator = ExtratorFalso(duracao_s=901)
    caso_de_uso, _, publicador = montar(tmp_path, solicitacao, extrator)

    caso_de_uso.processar(solicitacao, threading.Event(), tentativa=1)

    assert not extrator.extraiu
    assert publicador.eventos[0].payload["codigo"] == "VIDEO_INVALIDO"


def test_arquivo_ausente_vira_video_falhou(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento
) -> None:
    caso_de_uso, armazenamento, publicador = montar(tmp_path, solicitacao, ExtratorFalso())
    armazenamento.falhar_download = ArquivoAusente("404")

    caso_de_uso.processar(solicitacao, threading.Event(), tentativa=1)

    assert publicador.eventos[0].payload["codigo"] == "ARQUIVO_AUSENTE"


@pytest.mark.parametrize("erro", [ConnectionError("S3 fora"), JobCancelado("SIGTERM")])
def test_erro_passageiro_e_cancelamento_propagam_sem_publicar(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento, erro: Exception
) -> None:
    caso_de_uso, armazenamento, publicador = montar(tmp_path, solicitacao, ExtratorFalso())
    armazenamento.falhar_download = erro

    with pytest.raises(type(erro)):
        caso_de_uso.processar(solicitacao, threading.Event(), tentativa=1)

    assert publicador.eventos == []
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    "erro",
    [JobCancelado("SIGTERM"), ProcessoInterrompido("OOM"), SemEspacoEmDisco("disco cheio")],
)
def test_erro_passageiro_na_extracao_propaga_e_nao_sobra_diretorio(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento, erro: Exception
) -> None:
    caso_de_uso, armazenamento, publicador = montar(tmp_path, solicitacao, ExtratorFalso(erro=erro))

    with pytest.raises(type(erro)):
        caso_de_uso.processar(solicitacao, threading.Event(), tentativa=1)

    assert publicador.eventos == []
    assert list(tmp_path.iterdir()) == []
    assert not any(chave.startswith("zips/") for chave in armazenamento.objetos)


def test_falha_no_upload_nao_publica_e_limpa_o_diretorio(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento
) -> None:
    caso_de_uso, armazenamento, publicador = montar(tmp_path, solicitacao, ExtratorFalso())
    armazenamento.falhar_ao_enviar = True

    with pytest.raises(ConnectionError):
        caso_de_uso.processar(solicitacao, threading.Event(), tentativa=1)

    assert publicador.eventos == []
    assert list(tmp_path.iterdir()) == []


def test_cancelado_antes_do_download_nao_baixa(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento
) -> None:
    extrator = ExtratorFalso()
    caso_de_uso, _, publicador = montar(tmp_path, solicitacao, extrator)
    cancelar = threading.Event()
    cancelar.set()

    with pytest.raises(JobCancelado):
        caso_de_uso.processar(solicitacao, cancelar, tentativa=1)

    assert extrator.videos_recebidos == []
    assert publicador.eventos == []
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    ("duracao", "evento"),
    [(900.0, TipoEvento.VIDEO_PROCESSADO), (900.5, TipoEvento.VIDEO_FALHOU)],
)
def test_fronteira_da_duracao_maxima(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento, duracao: float, evento: TipoEvento
) -> None:
    caso_de_uso, _, publicador = montar(tmp_path, solicitacao, ExtratorFalso(duracao_s=duracao))

    caso_de_uso.processar(solicitacao, threading.Event(), tentativa=1)

    assert publicador.eventos[0].event_type is evento


def test_falha_ao_publicar_video_falhou_propaga_para_a_mensagem_ficar(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento
) -> None:
    caso_de_uso, _, publicador = montar(tmp_path, solicitacao, ExtratorFalso(frames=0))
    publicador.falhar = True

    with pytest.raises(ConnectionError):
        caso_de_uso.processar(solicitacao, threading.Event(), tentativa=1)


def test_mesma_solicitacao_duas_vezes_processa_uma_vez_e_publica_dois_eventos_iguais(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento
) -> None:
    extrator = ExtratorFalso(frames=7)
    caso_de_uso, armazenamento, publicador = montar(tmp_path, solicitacao, extrator)

    caso_de_uso.processar(solicitacao, threading.Event(), tentativa=1)
    caso_de_uso.processar(solicitacao, threading.Event(), tentativa=1)

    assert extrator.extracoes == 1
    assert armazenamento.downloads == 1
    primeiro, segundo = publicador.eventos
    assert primeiro.event_type is segundo.event_type is TipoEvento.VIDEO_PROCESSADO
    assert (
        primeiro.payload
        == segundo.payload
        == {
            "chaveZip": f"zips/{USER_ID}/{solicitacao.video_id}.zip",
            "qtdFrames": 7,
        }
    )


@pytest.mark.parametrize("metadados", [{}, {"frames": "abc"}, {"frames": "0"}])
def test_zip_existente_sem_metadata_valida_e_reprocessado(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento, metadados: dict[str, str]
) -> None:
    extrator = ExtratorFalso(frames=4)
    caso_de_uso, armazenamento, publicador = montar(tmp_path, solicitacao, extrator)
    chave = f"zips/{USER_ID}/{solicitacao.video_id}.zip"
    armazenamento.objetos[chave] = b"zip incompleto"
    armazenamento.metadados_gravados[chave] = metadados

    caso_de_uso.processar(solicitacao, threading.Event(), tentativa=1)

    assert extrator.extracoes == 1
    assert publicador.eventos[0].payload["qtdFrames"] == 4


@pytest.mark.parametrize("dimensoes", [(1920, 1080), (1080, 1920), (640, 480)])
def test_resolucao_ate_o_maximo_e_aceita_em_pe_ou_deitada(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento, dimensoes: tuple[int, int]
) -> None:
    extrator = ExtratorFalso()
    extrator.dimensoes = dimensoes
    caso_de_uso, _, publicador = montar(tmp_path, solicitacao, extrator)

    caso_de_uso.processar(solicitacao, threading.Event(), tentativa=1)

    [evento] = publicador.eventos
    assert evento.event_type is TipoEvento.VIDEO_PROCESSADO


@pytest.mark.parametrize("dimensoes", [(1922, 1080), (1920, 1082), (3840, 2160), (2160, 3840)])
def test_resolucao_acima_do_maximo_e_invalida_sem_extrair(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento, dimensoes: tuple[int, int]
) -> None:
    extrator = ExtratorFalso()
    extrator.dimensoes = dimensoes
    caso_de_uso, _, publicador = montar(tmp_path, solicitacao, extrator)

    caso_de_uso.processar(solicitacao, threading.Event(), tentativa=1)

    [evento] = publicador.eventos
    assert evento.event_type is TipoEvento.VIDEO_FALHOU
    assert evento.payload["codigo"] == "VIDEO_INVALIDO"
    assert not extrator.extraiu
    assert list(tmp_path.iterdir()) == []


def test_duracao_desconhecida_extrai_com_limite_de_tempo(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento
) -> None:
    extrator = ExtratorFalso(duracao_s=None, frames=12)
    caso_de_uso, _, publicador = montar(tmp_path, solicitacao, extrator)

    caso_de_uso.processar(solicitacao, threading.Event(), tentativa=1)

    assert extrator.limites == [902]
    assert publicador.eventos[0].payload["qtdFrames"] == 12


def test_duracao_desconhecida_e_frames_acima_do_maximo_e_invalido(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento
) -> None:
    caso_de_uso, _, publicador = montar(
        tmp_path, solicitacao, ExtratorFalso(duracao_s=None, frames=902)
    )

    caso_de_uso.processar(solicitacao, threading.Event(), tentativa=1)

    assert publicador.eventos[0].payload["codigo"] == "VIDEO_INVALIDO"
    assert list(tmp_path.iterdir()) == []


def test_timeout_na_primeira_tentativa_propaga_e_na_segunda_vira_video_falhou(
    tmp_path: Path, solicitacao: SolicitacaoDeProcessamento
) -> None:
    caso_de_uso, _, publicador = montar(
        tmp_path, solicitacao, ExtratorFalso(erro=TempoEsgotado("600 s"))
    )

    with pytest.raises(TempoEsgotado):
        caso_de_uso.processar(solicitacao, threading.Event(), tentativa=1)
    assert publicador.eventos == []

    caso_de_uso.processar(solicitacao, threading.Event(), tentativa=2)
    assert publicador.eventos[0].payload["codigo"] == "TEMPO_ESGOTADO"
    assert list(tmp_path.iterdir()) == []


def test_nome_do_arquivo_do_usuario_nao_vira_caminho_local(tmp_path: Path) -> None:
    video_id = str(uuid.uuid4())
    chave = f"videos/{USER_ID}/{video_id}/..\\..\\pwned;rm -rf.MP4"
    solicitacao = SolicitacaoDeProcessamento.do_json(
        solicitacao_json(video_id, payload={"chaveVideo": chave})
    )
    extrator = ExtratorFalso()
    caso_de_uso, _, _ = montar(tmp_path, solicitacao, extrator)

    caso_de_uso.processar(solicitacao, threading.Event(), tentativa=1)

    [video] = extrator.videos_recebidos
    assert video.name == "video.mp4"
    assert video.parent.parent == tmp_path
