#!/usr/bin/env python3
"""Explicit adapter around the legacy v8 engine module.

This keeps AMR from reaching directly into arbitrary globals while we migrate
the bot toward a real TradingEngine.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Optional


@dataclass
class EngineContext:
    base: Any

    @property
    def symbols(self) -> list[str]:
        return list(getattr(self.base, "SYMBOLS", []))

    def set_symbols(self, symbols: list[str]) -> None:
        self.base.SYMBOLS = list(symbols)
        try:
            self.base.SYMBOL_TO_CURRENCY = {s: s.split("/")[0].replace("1000", "") for s in symbols}
        except Exception:
            pass
        try:
            symbol_to_binance = getattr(self.base, "SYMBOL_TO_BINANCE", {})
            for symbol in symbols:
                symbol_to_binance.setdefault(
                    symbol,
                    symbol.replace("/USDT:USDT", "USDT").replace("/", "").replace(":", ""),
                )
            self.base.SYMBOL_TO_BINANCE = symbol_to_binance
        except Exception:
            pass

    @property
    def symbol_blacklist(self) -> set[str]:
        return set(getattr(self.base, "SYMBOL_BLACKLIST", set()))

    def parse_symbols(self, raw: str) -> list[str]:
        parser = getattr(self.base, "_parse_trade_symbols_env", None)
        if callable(parser):
            return parser(raw)
        return [self.normalize_symbol(item.strip()) for item in raw.split(",") if item.strip()]

    def normalize_symbol(self, symbol: str) -> str:
        normalizer = getattr(self.base, "_normalize_trade_symbol", None)
        return normalizer(symbol) if callable(normalizer) else symbol

    @property
    def exchange(self) -> Any:
        return getattr(self.base, "exchange", None)

    @property
    def timeframe(self) -> str:
        return getattr(self.base, "TIMEFRAME", "5m")

    @property
    def positions(self) -> dict:
        return getattr(self.base, "positions", {})

    def list_positions(self) -> list[tuple[str, dict]]:
        return list(self.positions.items())

    def position_symbols(self) -> list[str]:
        return list(self.positions.keys())

    def position_limit_snapshot(self) -> dict[str, dict]:
        return {
            symbol: {
                "side": str(position.get("side", "")).upper(),
                "closed": bool(position.get("closed", False)),
            }
            for symbol, position in self.list_positions()
        }

    def has_position(self, symbol: str) -> bool:
        return symbol in self.positions

    def get_position(self, symbol: str) -> Optional[dict]:
        return self.positions.get(symbol)

    def set_position(self, symbol: str, position: dict) -> None:
        normalizer = getattr(self.base, "normalize_position_state", None)
        self.positions[symbol] = normalizer(position) if callable(normalizer) else position

    def indicator(self, symbol: str) -> Optional[dict]:
        return getattr(self.base, "latest_indicators", {}).get(symbol)

    def ohlcv(self, symbol: str) -> list:
        return getattr(self.base, "ohlcv_cache", {}).get(symbol, [])

    def ohlcv_htf(self, symbol: str) -> list:
        return getattr(self.base, "ohlcv_htf_cache", {}).get(symbol, [])

    @property
    def current_regime(self) -> Optional[str]:
        return getattr(self.base, "current_regime", None)

    def set_current_regime(self, regime: str) -> None:
        self.base.current_regime = regime

    @property
    def daily_pnl(self) -> float:
        return float(getattr(self.base, "daily_pnl", 0.0) or 0.0)

    @property
    def equity(self) -> Optional[float]:
        value = getattr(self.base, "current_equity", None)
        if value is None:
            value = getattr(self.base, "session_peak_equity", None)
        return float(value) if value is not None else None

    async def open_trade(self, *args, **kwargs) -> Any:
        return await self.base.open_trade(*args, **kwargs)

    async def close_trade(self, symbol: str, reason: str) -> Any:
        close_fn = getattr(self.base, "close_trade", getattr(self.base, "close_position", None))
        if close_fn is None:
            return None
        return await close_fn(symbol, reason=reason)

    def update_exchange_sl_order(self, symbol: str, side: str, amount: float, stop_price: float) -> None:
        update_fn = getattr(self.base, "_update_exchange_sl_order", None)
        if callable(update_fn):
            self.fire_and_forget(update_fn(symbol, side, amount, stop_price))

    async def run_main(self) -> Any:
        return await self.base.main()

    def save_positions(self) -> None:
        save_fn = getattr(self.base, "save_positions", None)
        if callable(save_fn):
            save_fn()

    def fire_and_forget(self, coro) -> None:
        faf = getattr(self.base, "fire_and_forget", None)
        if callable(faf):
            faf(coro)

    def register_trade_event_sink(self, sink: Callable[[dict], None]) -> bool:
        register = getattr(self.base, "register_trade_event_sink", None)
        if not callable(register):
            return False
        register(sink)
        return True

    def install_strategy_scan(self, scan_callable: Callable[..., Any]) -> None:
        self.base.scan_signals = scan_callable
