import sys
import types
from typing import Any

import pytest

from video_worker.adapters import observabilidade


class AgenteFalso(types.ModuleType):
    def __init__(self) -> None:
        super().__init__("newrelic.agent")
        self.chamadas: list[tuple[str, Any]] = []

    def initialize(self) -> None:
        self.chamadas.append(("initialize", None))

    def register_application(self, timeout: float) -> None:
        self.chamadas.append(("register_application", timeout))

    def shutdown_agent(self, timeout: float) -> None:
        self.chamadas.append(("shutdown_agent", timeout))

    def application(self) -> str:
        return "app"

    def add_custom_attribute(self, chave: str, valor: Any) -> None:
        self.chamadas.append(("atributo", (chave, valor)))

    def BackgroundTask(self, app: str, name: str, group: str) -> Any:  # noqa: N802 - API do agente
        chamadas = self.chamadas

        class _Contexto:
            def __enter__(self) -> None:
                chamadas.append(("background_task", (app, name, group)))

            def __exit__(self, *_: object) -> None:
                chamadas.append(("fim_background_task", name))

        return _Contexto()


@pytest.fixture
def agente(monkeypatch: pytest.MonkeyPatch) -> AgenteFalso:
    falso = AgenteFalso()
    pacote = types.ModuleType("newrelic")
    monkeypatch.setattr(pacote, "agent", falso, raising=False)
    monkeypatch.setitem(sys.modules, "newrelic", pacote)
    monkeypatch.setitem(sys.modules, "newrelic.agent", falso)
    monkeypatch.setattr(observabilidade, "_ativo", False)
    return falso


def test_sem_license_key_nao_ativa_e_tarefa_vira_no_op(agente: AgenteFalso) -> None:
    assert observabilidade.iniciar_new_relic({}) is False

    with observabilidade.tarefa_em_background("processar_video", {"video_id": "v"}):
        pass
    observabilidade.encerrar_new_relic()

    assert agente.chamadas == []


def test_com_license_key_registra_tarefa_em_background_e_encerra(agente: AgenteFalso) -> None:
    assert observabilidade.iniciar_new_relic({"NEW_RELIC_LICENSE_KEY": "x"}) is True

    with observabilidade.tarefa_em_background("processar_video", {"video_id": "v-1"}):
        pass
    observabilidade.encerrar_new_relic()

    assert agente.chamadas == [
        ("initialize", None),
        ("register_application", 10.0),
        ("background_task", ("app", "processar_video", "Job")),
        ("atributo", ("video_id", "v-1")),
        ("fim_background_task", "processar_video"),
        ("shutdown_agent", 10.0),
    ]
