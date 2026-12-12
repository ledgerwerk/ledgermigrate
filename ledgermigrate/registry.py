from __future__ import annotations

from .provider import ToolProvider
from .tools.archledger.provider import ArchledgerProvider
from .tools.releaseledger.provider import ReleaseledgerProvider
from .tools.taskledger.provider import TaskledgerProvider

_PROVIDERS: dict[str, ToolProvider] = {
    "taskledger": TaskledgerProvider(),
    "releaseledger": ReleaseledgerProvider(),
    "archledger": ArchledgerProvider(),
}


def provider_names() -> tuple[str, ...]:
    return tuple(sorted(_PROVIDERS))


def get_provider(name: str) -> ToolProvider:
    try:
        return _PROVIDERS[name]
    except KeyError as exc:
        raise KeyError(
            f"Unknown migration provider {name!r}; "
            f"choose from {', '.join(provider_names())}."
        ) from exc
