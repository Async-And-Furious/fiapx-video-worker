import threading

import pytest

from tests.mensagens import solicitacao_json
from video_worker.application.processador_pendente import (
    ProcessadorPendente,
    ProcessamentoNaoImplementado,
)
from video_worker.domain.eventos import SolicitacaoDeProcessamento


def test_falha_para_a_mensagem_continuar_na_fila() -> None:
    solicitacao = SolicitacaoDeProcessamento.do_json(solicitacao_json())

    with pytest.raises(ProcessamentoNaoImplementado):
        ProcessadorPendente().processar(solicitacao, threading.Event())
