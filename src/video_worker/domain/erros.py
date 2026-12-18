"""Erros de processamento do vídeo.

``ErroPermanente``: tentar de novo não adianta (vídeo corrompido, sem frames...).
A classificação e o que fazer com cada um ficam na fiapx-video-api#24.
"""


class ErroDeProcessamento(Exception):
    """Base dos erros conhecidos do processamento de um vídeo."""


class ErroPermanente(ErroDeProcessamento):
    codigo = "VIDEO_INVALIDO"
    motivo = "O arquivo enviado não é um vídeo válido."


class VideoInvalido(ErroPermanente):
    """O ffprobe/ffmpeg não lê o arquivo, ou a duração passa do máximo."""


class SemFrames(ErroPermanente):
    codigo = "SEM_FRAMES"
    motivo = "Não foi possível extrair imagens do vídeo."


class TempoEsgotado(ErroPermanente):
    codigo = "TEMPO_ESGOTADO"
    motivo = "O processamento do vídeo excedeu o tempo limite."


class ArquivoAusente(ErroPermanente):
    codigo = "ARQUIVO_AUSENTE"
    motivo = "O arquivo do vídeo não foi encontrado."
