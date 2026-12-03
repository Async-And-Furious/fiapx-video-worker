"""Erros de processamento do vídeo e a classificação deles (fiapx-video-api#24).

- **Permanente**: tentar de novo não adianta (vídeo corrompido, sem frames, longo
  demais, arquivo ausente; timeout do ffmpeg a partir da 2ª tentativa). Vira
  ``VideoFalhou`` na hora e a mensagem é apagada.
- **Passageiro**: qualquer outro erro (S3 ou SQS fora, timeout de rede). A mensagem
  fica na fila e volta quando a visibilidade expira, até o ``maxReceiveCount``; depois,
  a DLQ.
- **Cancelado**: desligamento do pod; a mensagem também volta para a fila.

``motivo`` vai para o usuário (e-mail e ``mensagem_erro``): curto e sem detalhe técnico.
"""

from dataclasses import dataclass
from enum import StrEnum


class CodigoDeErro(StrEnum):
    VIDEO_INVALIDO = "VIDEO_INVALIDO"
    SEM_FRAMES = "SEM_FRAMES"
    TEMPO_ESGOTADO = "TEMPO_ESGOTADO"
    ARQUIVO_AUSENTE = "ARQUIVO_AUSENTE"
    TENTATIVAS_ESGOTADAS = "TENTATIVAS_ESGOTADAS"


MOTIVOS: dict[CodigoDeErro, str] = {
    CodigoDeErro.VIDEO_INVALIDO: "O arquivo enviado não é um vídeo válido.",
    CodigoDeErro.SEM_FRAMES: "Não foi possível extrair imagens do vídeo.",
    CodigoDeErro.TEMPO_ESGOTADO: "O processamento do vídeo excedeu o tempo limite.",
    CodigoDeErro.ARQUIVO_AUSENTE: "O arquivo do vídeo não foi encontrado.",
    CodigoDeErro.TENTATIVAS_ESGOTADAS: "Não foi possível processar o vídeo após várias tentativas.",
}


class ErroDeProcessamento(Exception):
    """Base dos erros conhecidos do processamento de um vídeo."""


class ErroPermanente(ErroDeProcessamento):
    codigo: CodigoDeErro = CodigoDeErro.VIDEO_INVALIDO

    @property
    def motivo(self) -> str:
        return MOTIVOS[self.codigo]


class VideoInvalido(ErroPermanente):
    """O ffprobe/ffmpeg não lê o arquivo, ou a duração passa do máximo."""


class SemFrames(ErroPermanente):
    codigo = CodigoDeErro.SEM_FRAMES


class TempoEsgotado(ErroDeProcessamento):
    """O ffmpeg passou do timeout.

    Na 1ª tentativa é passageiro: com 2 jobs por pod, o timeout pode vir de CPU limitada
    (throttling) e não do arquivo. A partir da 2ª tentativa, permanente.
    """

    codigo = CodigoDeErro.TEMPO_ESGOTADO


class ArquivoAusente(ErroPermanente):
    """``NoSuchKey`` (404) no vídeo. O 403 é tratado como passageiro (ver adapters/s3.py)."""

    codigo = CodigoDeErro.ARQUIVO_AUSENTE


class TipoDeErro(StrEnum):
    PERMANENTE = "permanente"
    PASSAGEIRO = "passageiro"
    CANCELADO = "cancelado"


@dataclass(frozen=True, slots=True)
class Classificacao:
    tipo: TipoDeErro
    codigo: CodigoDeErro | None = None

    @property
    def motivo(self) -> str | None:
        return MOTIVOS[self.codigo] if self.codigo else None


class Cancelamento(Exception):
    """Base de interrupções por desligamento (não é erro do vídeo)."""


def classificar_erro(erro: BaseException, tentativa: int = 1) -> Classificacao:
    """Único lugar que decide se um erro é permanente, passageiro ou cancelamento.

    ``tentativa`` é o ``ApproximateReceiveCount`` da mensagem.
    """
    if isinstance(erro, Cancelamento):
        return Classificacao(TipoDeErro.CANCELADO)
    if isinstance(erro, TempoEsgotado):
        if tentativa >= 2:
            return Classificacao(TipoDeErro.PERMANENTE, erro.codigo)
        return Classificacao(TipoDeErro.PASSAGEIRO)
    if isinstance(erro, ErroPermanente):
        return Classificacao(TipoDeErro.PERMANENTE, erro.codigo)
    return Classificacao(TipoDeErro.PASSAGEIRO)
