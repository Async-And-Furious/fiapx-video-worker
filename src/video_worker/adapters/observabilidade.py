"""Agente Python da New Relic em modo de tarefa em background.

O worker não recebe requisição web: cada job é registrado como *background task*
(ver ``tarefa_em_background``). O agente só é ativado com ``NEW_RELIC_LICENSE_KEY``
definida; sem ela (testes, execução local) tudo vira no-op.
"""

import logging
from collections.abc import Iterator, Mapping
from contextlib import contextmanager, nullcontext
from typing import Any

logger = logging.getLogger(__name__)

_ativo = False


def iniciar_new_relic(env: Mapping[str, str]) -> bool:
    global _ativo  # noqa: PLW0603 - estado do agente é global no próprio newrelic
    if not env.get("NEW_RELIC_LICENSE_KEY"):
        logger.info("New Relic desativado: NEW_RELIC_LICENSE_KEY ausente")
        return False
    import newrelic.agent  # noqa: PLC0415 - import tardio: só carrega o agente quando ativo

    # Sem arquivo .ini: o agente lê NEW_RELIC_APP_NAME, NEW_RELIC_LICENSE_KEY etc. do ambiente.
    newrelic.agent.initialize()
    newrelic.agent.register_application(timeout=10.0)
    _ativo = True
    logger.info("New Relic ativado", extra={"app_name": env.get("NEW_RELIC_APP_NAME")})
    return True


def encerrar_new_relic() -> None:
    global _ativo  # noqa: PLW0603
    if not _ativo:
        return
    import newrelic.agent  # noqa: PLC0415

    newrelic.agent.shutdown_agent(timeout=10.0)
    _ativo = False


class MetricasNewRelic:
    """Eventos customizados de negócio (#28). Sem o agente ativo, não faz nada.

    Consulta da duração média: ``SELECT average(duracao_ms) FROM VideoProcessadoMetric``.
    """

    def video_processado(
        self, video_id: str, duracao_ms: int, qtd_frames: int, bytes_zip: int
    ) -> None:
        self._registrar(
            "VideoProcessadoMetric",
            {
                "video_id": video_id,
                "duracao_ms": duracao_ms,
                "qtd_frames": qtd_frames,
                "bytes_zip": bytes_zip,
            },
        )

    def video_falhou(self, video_id: str, codigo: str) -> None:
        self._registrar("VideoFalhouMetric", {"video_id": video_id, "codigo": codigo})

    @staticmethod
    def _registrar(tipo: str, atributos: Mapping[str, Any]) -> None:
        if not _ativo:
            return
        import newrelic.agent  # noqa: PLC0415

        try:
            # application explícita: o tratador da DLQ roda fora de uma transação.
            newrelic.agent.record_custom_event(
                tipo, dict(atributos), application=newrelic.agent.application()
            )
        except Exception:
            # Métrica nunca derruba o job: o resultado já foi publicado.
            logger.warning("falha ao registrar evento na New Relic", exc_info=True)


@contextmanager
def tarefa_em_background(nome: str, atributos: Mapping[str, Any] | None = None) -> Iterator[None]:
    """Registra o bloco como uma transação *non-web* na New Relic."""
    if not _ativo:
        with nullcontext():
            yield
        return
    import newrelic.agent  # noqa: PLC0415

    with newrelic.agent.BackgroundTask(newrelic.agent.application(), name=nome, group="Job"):
        for chave, valor in (atributos or {}).items():
            newrelic.agent.add_custom_attribute(chave, valor)
        yield
