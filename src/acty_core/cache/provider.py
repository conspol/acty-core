"""Cache provider protocol (lifecycle only, no request-building)."""

from __future__ import annotations

from typing import Any, Mapping, Protocol


class CacheProvider(Protocol):
    """Provider interface for explicit/implicit cache lifecycle."""

    name: str

    def fingerprint(self, primer: Any, context: Mapping[str, Any] | None = None) -> str: ...

    async def create(self, primer: Any, context: Mapping[str, Any] | None = None) -> str | None: ...

    async def wait_ready(self, provider_ref: str, timeout_s: float | None = None) -> None: ...

    async def invalidate(self, provider_ref: str) -> None: ...
