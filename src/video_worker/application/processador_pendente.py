"""Processador provisório até a fiapx-video-api#23 (extração dos frames e zip)."""

import logging
import threading

from video_worker.domain.eventos import SolicitacaoDeProcessamento

logger = logging.getLogger(__name__)


class ProcessamentoNaoImplementado(RuntimeError):
    pass


class ProcessadorPendente:
    """Não apaga a mensagem: ela volta à fila e nada se perde até o processador real chegar."""

    def processar(self, solicitacao: SolicitacaoDeProcessamento, cancelar: threading.Event) -> None:
        del cancelar
        logger.warning(
            "processamento ainda não implementado (fiapx-video-api#23)",
            extra={"video_id": solicitacao.video_id},
        )
        raise ProcessamentoNaoImplementado(solicitacao.video_id)
