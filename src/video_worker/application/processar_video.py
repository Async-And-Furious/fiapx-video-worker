"""Caso de uso ProcessarVideo: vídeo no S3 → zip de frames no S3.

Regra do projeto base (main.go, processVideo): 1 frame por segundo com ffmpeg, saída
``frame_%04d.png``, zero frames é falha. Aqui fora da requisição HTTP e sem disco
compartilhado: cada job usa um diretório temporário próprio, apagado no fim.

Resiliência (fiapx-video-api#24):

- **Idempotência**: se o zip do vídeo já existe, só republica ``VideoProcessado``.
- **Erro permanente**: publica ``VideoFalhou`` e retorna normalmente, para a mensagem
  ser apagada (tentar de novo não adianta).
- **Erro passageiro**: propaga; a mensagem fica na fila e volta depois.
"""

import logging
import tempfile
import threading
import time
from pathlib import Path

from video_worker.application.empacotamento import empacotar_frames
from video_worker.application.idempotencia import METADADO_FRAMES, frames_do_zip_existente
from video_worker.application.portas import (
    ArmazenamentoDeArquivos,
    ExtratorDeFrames,
    MetricasDeProcessamento,
    PublicadorDeEventos,
    SemMetricas,
)
from video_worker.domain.erros import SemFrames, TipoDeErro, VideoInvalido, classificar_erro
from video_worker.domain.eventos import (
    SolicitacaoDeProcessamento,
    video_falhou,
    video_processado,
)
from video_worker.domain.video import LimitesDoVideo, chave_zip, nome_local_do_video

logger = logging.getLogger(__name__)


class ProcessarVideo:
    def __init__(  # noqa: PLR0913 - as dependências do caso de uso, injetadas pelo main
        self,
        armazenamento: ArmazenamentoDeArquivos,
        extrator: ExtratorDeFrames,
        publicador: PublicadorDeEventos,
        limites: LimitesDoVideo,
        diretorio_temporario: str | None = None,
        *,
        metricas: MetricasDeProcessamento | None = None,
    ) -> None:
        self._armazenamento = armazenamento
        self._metricas = metricas or SemMetricas()
        self._extrator = extrator
        self._publicador = publicador
        self._limites = limites
        self._diretorio_temporario = diretorio_temporario

    def processar(
        self,
        solicitacao: SolicitacaoDeProcessamento,
        cancelar: threading.Event,
        tentativa: int,
    ) -> None:
        contexto = {"video_id": solicitacao.video_id, "user_id": solicitacao.user_id}
        destino = chave_zip(solicitacao.user_id, solicitacao.video_id)
        inicio = time.monotonic()
        bytes_zip: int | None = None  # None: zip já existia, nada foi processado agora
        try:
            qtd_frames = frames_do_zip_existente(self._armazenamento, destino)
            if qtd_frames is not None:
                logger.info(
                    "zip já existe; republicando VideoProcessado sem reprocessar",
                    extra={**contexto, "qtd_frames": qtd_frames},
                )
            else:
                qtd_frames, bytes_zip = self._gerar_zip(solicitacao, destino, cancelar)
        except Exception as erro:
            classificacao = classificar_erro(erro, tentativa)
            if classificacao.tipo is not TipoDeErro.PERMANENTE or classificacao.codigo is None:
                raise
            logger.warning(
                "erro permanente; publicando VideoFalhou",
                extra={**contexto, "codigo": classificacao.codigo, "detalhe": str(erro)},
            )
            self._publicador.publicar(video_falhou(solicitacao, classificacao.codigo))
            self._metricas.video_falhou(solicitacao.video_id, str(classificacao.codigo))
            return

        self._publicador.publicar(video_processado(solicitacao, destino, qtd_frames))
        logger.info("VideoProcessado publicado", extra={**contexto, "qtd_frames": qtd_frames})
        # Republicação idempotente não conta: o vídeo já foi contado quando o zip foi gerado.
        if bytes_zip is not None:
            duracao_ms = round((time.monotonic() - inicio) * 1000)
            self._metricas.video_processado(solicitacao.video_id, duracao_ms, qtd_frames, bytes_zip)

    def _gerar_zip(
        self, solicitacao: SolicitacaoDeProcessamento, destino: str, cancelar: threading.Event
    ) -> tuple[int, int]:
        """Gera e envia o zip; devolve a quantidade de frames e o tamanho do zip em bytes."""
        contexto = {"video_id": solicitacao.video_id}
        with tempfile.TemporaryDirectory(
            prefix=f"job-{solicitacao.video_id}-", dir=self._diretorio_temporario
        ) as diretorio:
            pasta = Path(diretorio)
            video = pasta / nome_local_do_video(solicitacao.chave_video)
            self._armazenamento.baixar(solicitacao.chave_video, video, cancelar)
            logger.info("vídeo baixado", extra={**contexto, "bytes": video.stat().st_size})

            maximo = self._limites.duracao_s
            duracao = self._extrator.duracao_s(video, cancelar)
            if duracao is None:
                logger.warning(
                    "duração desconhecida; extraindo com limite de tempo", extra=contexto
                )
            elif duracao > maximo:
                raise VideoInvalido(f"duração de {duracao:.0f} s acima do máximo de {maximo} s")

            largura, altura = self._extrator.resolucao(video, cancelar)
            if not self._limites.aceita_resolucao(largura, altura):
                raise VideoInvalido(
                    f"resolução de {largura}x{altura} acima do máximo de "
                    f"{self._limites.largura}x{self._limites.altura}"
                )

            pasta_frames = pasta / "frames"
            pasta_frames.mkdir()
            # Lê até 2 s além do máximo: o bastante para detectar vídeo longo demais quando a
            # duração era desconhecida, sem encher o disco.
            frames = self._extrator.extrair(video, pasta_frames, cancelar, limite_s=maximo + 2)
            if not frames:
                raise SemFrames("o ffmpeg não gerou nenhuma imagem")
            if len(frames) > maximo + 1:
                raise VideoInvalido(f"{len(frames)} frames: vídeo acima do máximo de {maximo} s")
            video.unlink()  # libera disco antes de montar o zip
            logger.info(
                "frames extraídos",
                extra={
                    **contexto,
                    "qtd_frames": len(frames),
                    "duracao_video_s": None if duracao is None else round(duracao, 1),
                },
            )

            arquivo_zip = pasta / "frames.zip"
            qtd_frames = empacotar_frames(frames, arquivo_zip)
            self._armazenamento.enviar(arquivo_zip, destino, {METADADO_FRAMES: str(qtd_frames)})
            bytes_zip = arquivo_zip.stat().st_size
            logger.info("zip enviado", extra={**contexto, "chave_zip": destino, "bytes": bytes_zip})
        return qtd_frames, bytes_zip
