"""Regras do vídeo herdadas do projeto base (main.go) e do layout do S3 (fiapx-video-api#4)."""

from pathlib import PurePosixPath

EXTENSOES_ACEITAS = frozenset({".mp4", ".avi", ".mov", ".mkv", ".wmv", ".flv", ".webm"})
FRAMES_POR_SEGUNDO = 1
PADRAO_FRAME = "frame_%04d.png"


def chave_zip(user_id: str, video_id: str) -> str:
    return f"zips/{user_id}/{video_id}.zip"


def nome_local_do_video(chave_video: str) -> str:
    """Nome do arquivo local do vídeo, sem nada vindo do usuário além da extensão aceita.

    O nome original vem do usuário; usá-lo como caminho local abriria espaço para
    path traversal. Só a extensão é reaproveitada, e só se estiver na lista do projeto.
    """
    extensao = PurePosixPath(chave_video).suffix.lower()
    return f"video{extensao}" if extensao in EXTENSOES_ACEITAS else "video"
