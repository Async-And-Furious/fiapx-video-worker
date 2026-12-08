import pytest

from video_worker.domain.video import chave_zip, nome_local_do_video


def test_chave_do_zip_segue_o_layout_da_issue_4() -> None:
    assert chave_zip("u-1", "v-1") == "zips/u-1/v-1.zip"


@pytest.mark.parametrize(
    ("chave", "nome"),
    [
        ("videos/u/v/ferias.mp4", "video.mp4"),
        ("videos/u/v/FERIAS.MKV", "video.mkv"),
        ("videos/u/v/clipe.webm", "video.webm"),
        ("videos/u/v/script.sh", "video"),
        ("videos/u/v/sem-extensao", "video"),
        ("videos/u/v/../../etc/passwd", "video"),
    ],
)
def test_nome_local_usa_so_a_extensao_aceita(chave: str, nome: str) -> None:
    assert nome_local_do_video(chave) == nome
