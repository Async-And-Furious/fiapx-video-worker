"""Configuração do worker, lida de variáveis de ambiente (ConfigMap no Kubernetes).

Valores padrão conforme a ADR-0003 (fiapx-video-api#3).
"""

import tempfile
from collections.abc import Callable, Mapping
from dataclasses import dataclass


class ErroDeConfiguracao(ValueError):
    """Configuração ausente ou inválida. O worker não sobe."""


@dataclass(frozen=True, slots=True)
class Configuracao:
    fila_jobs_url: str
    fila_jobs_dlq_url: str
    fila_resultados_url: str
    bucket: str
    regiao_aws: str = "us-east-2"
    nivel_log: str = "INFO"
    concorrencia: int = 2
    prazo_desligamento_s: int = 90
    visibilidade_s: int = 300
    intervalo_heartbeat_s: int = 60
    espera_long_polling_s: int = 20
    duracao_maxima_video_s: int = 900
    largura_maxima_video: int = 1920
    altura_maxima_video: int = 1080
    timeout_ffmpeg_s: int = 600
    diretorio_temporario: str = tempfile.gettempdir()
    publicar_processamento_iniciado: bool = False
    consumir_dlq: bool = True

    @classmethod
    def do_ambiente(cls, env: Mapping[str, str]) -> Configuracao:
        erros: list[str] = []

        def texto(nome: str, padrao: str | None = None) -> str:
            valor = env.get(nome, "").strip() or padrao
            if valor is None:
                erros.append(f"{nome} é obrigatória")
                return ""
            return valor

        def inteiro(nome: str, padrao: int, valido: Callable[[int], bool], regra: str) -> int:
            bruto = env.get(nome, "").strip()
            if not bruto:
                return padrao
            try:
                valor = int(bruto)
            except ValueError:
                erros.append(f"{nome} deve ser um número inteiro (recebido: {bruto!r})")
                return padrao
            if not valido(valor):
                erros.append(f"{nome} {regra} (recebido: {valor})")
            return valor

        def booleano(nome: str, padrao: bool) -> bool:
            bruto = env.get(nome, "").strip().lower()
            if not bruto:
                return padrao
            if bruto in {"true", "1", "sim"}:
                return True
            if bruto in {"false", "0", "nao", "não"}:
                return False
            erros.append(f"{nome} deve ser true ou false (recebido: {bruto!r})")
            return padrao

        positivo = "deve ser maior que zero"
        config = cls(
            fila_jobs_url=texto("FILA_JOBS_URL"),
            fila_jobs_dlq_url=texto("FILA_JOBS_DLQ_URL"),
            fila_resultados_url=texto("FILA_RESULTADOS_URL"),
            bucket=texto("BUCKET_ARQUIVOS"),
            regiao_aws=texto("AWS_REGION", "us-east-2"),
            nivel_log=texto("LOG_LEVEL", "INFO").upper(),
            concorrencia=inteiro("WORKER_CONCORRENCIA", 2, lambda v: v > 0, positivo),
            prazo_desligamento_s=inteiro(
                "PRAZO_DESLIGAMENTO_SEGUNDOS", 90, lambda v: v >= 0, "não pode ser negativo"
            ),
            visibilidade_s=inteiro(
                "VISIBILIDADE_SEGUNDOS",
                300,
                lambda v: 0 < v <= 43_200,
                "deve estar entre 1 e 43200",
            ),
            intervalo_heartbeat_s=inteiro(
                "INTERVALO_HEARTBEAT_SEGUNDOS", 60, lambda v: v > 0, positivo
            ),
            espera_long_polling_s=inteiro(
                "ESPERA_LONG_POLLING_SEGUNDOS",
                20,
                lambda v: 0 <= v <= 20,
                "deve estar entre 0 e 20",
            ),
            duracao_maxima_video_s=inteiro(
                "DURACAO_MAXIMA_VIDEO_SEGUNDOS", 900, lambda v: v > 0, positivo
            ),
            largura_maxima_video=inteiro("LARGURA_MAXIMA_VIDEO", 1920, lambda v: v > 0, positivo),
            altura_maxima_video=inteiro("ALTURA_MAXIMA_VIDEO", 1080, lambda v: v > 0, positivo),
            timeout_ffmpeg_s=inteiro("TIMEOUT_FFMPEG_SEGUNDOS", 600, lambda v: v > 0, positivo),
            diretorio_temporario=texto("DIRETORIO_TEMPORARIO", tempfile.gettempdir()),
            # Pendência do épico fiapx-video-api#20: desligado até o grupo decidir e a
            # video-api (#18) tratar o evento; sem isso ele iria para a DLQ de resultados.
            publicar_processamento_iniciado=booleano("PUBLICAR_PROCESSAMENTO_INICIADO", False),
            # Recomendação do épico #20, ainda pendente: desligável sem mudar código.
            consumir_dlq=booleano("CONSUMIR_DLQ", True),
        )
        if config.nivel_log not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
            erros.append(f"LOG_LEVEL inválido (recebido: {config.nivel_log!r})")
        if config.intervalo_heartbeat_s >= config.visibilidade_s:
            erros.append(
                "INTERVALO_HEARTBEAT_SEGUNDOS deve ser menor que VISIBILIDADE_SEGUNDOS, "
                "senão a mensagem volta para a fila no meio do job"
            )
        if erros:
            raise ErroDeConfiguracao("; ".join(erros))
        return config
