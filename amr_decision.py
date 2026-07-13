#!/usr/bin/env python3
"""Pure AMR decision primitives.

The goal is to make AMR's decision layer portable: Python orchestration can
build snapshots today, while a Rust service can consume the same shape later.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, Optional


TradeAction = Literal["HOLD", "OPEN_LONG", "OPEN_SHORT"]


@dataclass(frozen=True)
class MarketSnapshot:
    symbol: str
    has_position: bool = False
    loss_cooldown: bool = False
    blacklisted: bool = False
    indicators_available: bool = True
    candles_15m_count: Optional[int] = None
    candles_5m_count: Optional[int] = None
    regime: Optional[str] = None
    adx: Optional[float] = None
    structure: Optional[str] = None
    price: Optional[float] = None
    atr_pct: Optional[float] = None


@dataclass(frozen=True)
class AccountSnapshot:
    daily_stop: bool = False
    loss_pause: bool = False
    daily_pnl: float = 0.0


@dataclass(frozen=True)
class AmrDecisionConfig:
    allow_neutral_test: bool
    trend_adx_min: float
    min_price: float
    atr_min_pct: float


@dataclass(frozen=True)
class TradeDecision:
    action: TradeAction
    reason: str
    proceed: bool = False
    side: Optional[str] = None


def hold(reason: str) -> TradeDecision:
    return TradeDecision(action="HOLD", reason=reason, proceed=False)


def proceed(reason: str = "pass") -> TradeDecision:
    return TradeDecision(action="HOLD", reason=reason, proceed=True)


def build_amr_decision(
    symbol: str,
    market: MarketSnapshot,
    account: AccountSnapshot,
    config: AmrDecisionConfig,
) -> TradeDecision:
    """Evaluate deterministic AMR gates without touching runtime state."""
    if market.symbol != symbol:
        return hold("symbol_mismatch")
    if market.has_position:
        return hold("already_in_position")
    if market.loss_cooldown:
        return hold("loss_cooldown")
    if market.blacklisted:
        return hold("amr_blacklisted")
    if account.daily_stop:
        return hold("daily_stop")
    if account.loss_pause:
        return hold("global_loss_pause")
    if not market.indicators_available:
        return hold("no_indicators")

    if market.candles_15m_count is not None and market.candles_15m_count < 50:
        return hold("no_15m_data")

    regime = market.regime
    adx = market.adx
    structure = market.structure
    if regime is not None and adx is not None:
        if regime == "NEUTRAL" and adx < 15:
            return hold("neutral_regime")
        if regime == "NEUTRAL" and config.allow_neutral_test and structure == "NONE":
            return hold("neutral_no_structure")
        if regime.startswith("TREND") and adx < config.trend_adx_min:
            return hold(f"trend_adx_too_low:{adx:.1f}<{config.trend_adx_min:.0f}")

    if market.candles_5m_count is not None and market.candles_5m_count < 50:
        return hold("no_5m_data")

    if market.price is not None and market.price < config.min_price:
        return hold(f"price_too_low:{market.price:.6f}<{config.min_price}")

    if market.atr_pct is not None and market.atr_pct < config.atr_min_pct:
        return hold("atr_too_low")

    return proceed()
