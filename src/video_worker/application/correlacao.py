"""Campos de correlação do job atual (``video_id``, ``user_id``, ``event_id``).

Só biblioteca padrão (ADR-0002): o caso de uso abre o contexto, e o adapter de logs
(``adapters/logs.py``) põe os campos em todo log emitido dentro dele.
"""

from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from types import MappingProxyType

# Por thread: cada job roda na sua própria thread.
_SEM_CAMPOS: Mapping[str, str] = MappingProxyType({})
_CONTEXTO: ContextVar[Mapping[str, str]] = ContextVar("correlacao", default=_SEM_CAMPOS)


@contextmanager
def correlacao(*, video_id: str, user_id: str, event_id: str) -> Iterator[None]:
    """Põe ``video_id``, ``user_id`` e ``event_id`` em todo log emitido dentro do bloco.

    Vale também para os logs dos adapters. Um ``extra=`` explícito vence o contexto.
    """
    campos = {**_CONTEXTO.get(), "video_id": video_id, "user_id": user_id, "event_id": event_id}
    token = _CONTEXTO.set(campos)
    try:
        yield
    finally:
        _CONTEXTO.reset(token)


def campos_de_correlacao() -> Mapping[str, str]:
    return _CONTEXTO.get()
