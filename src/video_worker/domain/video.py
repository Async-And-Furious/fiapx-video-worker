"""Regras do vídeo herdadas do projeto base (main.go) e do layout do S3 (fiapx-video-api#4)."""

from dataclasses import dataclass
from pathlib import PurePosixPath

EXTENSOES_ACEITAS = frozenset({".mp4", ".avi", ".mov", ".mkv", ".wmv", ".flv", ".webm"})
FRAMES_POR_SEGUNDO = 1
PADRAO_FRAME = "frame_%04d.png"


@dataclass(frozen=True, slots=True)
class LimitesDoVideo:
    """Acima deles o vídeo é recusado: o disco do pod é dimensionado por esses valores."""

    duracao_s: int = 900
    largura: int = 1920
    altura: int = 1080

    def aceita_resolucao(self, largura: int, altura: int) -> bool:
        """Compara lado maior com lado maior: um vídeo em pé (1080x1920) também cabe."""
        maior, menor = max(largura, altura), min(largura, altura)
        return maior <= max(self.largura, self.altura) and menor <= min(self.largura, self.altura)


def chave_zip(user_id: str, video_id: str) -> str:
    return f"zips/{user_id}/{video_id}.zip"


def nome_local_do_video(chave_video: str) -> str:
    """Nome do arquivo local do vídeo, sem nada vindo do usuário além da extensão aceita.

    O nome original vem do usuário; usá-lo como caminho local abriria espaço para
    path traversal. Só a extensão é reaproveitada, e só se estiver na lista do projeto.
    """
    extensao = PurePosixPath(chave_video).suffix.lower()
    return f"video{extensao}" if extensao in EXTENSOES_ACEITAS else "video"
