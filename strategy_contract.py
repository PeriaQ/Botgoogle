#!/usr/bin/env python3
"""Small strategy contract used while migrating the bot away from monkey patches."""

from __future__ import annotations

from typing import Optional, Protocol


class Strategy(Protocol):
    """Trading strategy interface consumed by the engine layer."""

    name: str

    async def scan_signals(self, target_symbol: Optional[str] = None) -> None:
        """Scan all symbols or one symbol and place trades through the engine."""
        ...

