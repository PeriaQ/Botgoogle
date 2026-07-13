#!/usr/bin/env python3
"""
Signal Generator v3.3-final — Entry & Scoring Logic

Implements:
- Entry validation (TREND/SIDEWAYS)
- Score calculation (BASE +40 → max 100+)
- ATR filtering
- Position frequency control
"""

import numpy as np
from typing import Dict, List, Optional, Tuple
from dataclasses import dataclass, field
import logging

logger = logging.getLogger("signal_gen")


def calculate_atr(highs: np.ndarray, lows: np.ndarray, closes: np.ndarray, period: int = 14) -> float:
    """Calculate ATR(period) using Wilder's smoothing (matches TA-Lib)."""
    if len(closes) < period + 1:
        return 0.0
    
    try:
        # True Range
        tr1 = highs - lows
        tr2 = np.abs(highs - np.roll(closes, 1))
        tr3 = np.abs(lows - np.roll(closes, 1))
        tr = np.maximum(tr1, np.maximum(tr2, tr3))
        tr = tr[1:]  # Remove first NaN
        
        # Wilder's smoothing: seed with SMA, then exponential
        if len(tr) < period:
            return float(np.mean(tr))
        atr_val = float(np.mean(tr[:period]))
        for i in range(period, len(tr)):
            atr_val = (atr_val * (period - 1) + tr[i]) / period
        return atr_val
    except Exception:
        return 0.0


def calculate_ema(closes: np.ndarray, period: int) -> float:
    """Calculate EMA(period) for last candle"""
    if len(closes) < period:
        return float(closes[-1])
    
    multiplier = 2.0 / (period + 1)
    ema = float(closes[0])
    for price in closes[1:]:
        ema = price * multiplier + ema * (1 - multiplier)
    return ema


def calculate_ema_series(values: np.ndarray, period: int) -> np.ndarray:
    """Calculate full EMA series with the first value as the seed."""
    values = np.asarray(values, dtype=float)
    if len(values) == 0:
        return values

    multiplier = 2.0 / (period + 1)
    out = np.empty_like(values, dtype=float)
    out[0] = values[0]
    for i in range(1, len(values)):
        out[i] = values[i] * multiplier + out[i - 1] * (1 - multiplier)
    return out


def calculate_rsi(closes: np.ndarray, period: int = 14) -> float:
    """Calculate RSI(period) using Wilder's smoothing (matches TA-Lib/TradingView)."""
    if len(closes) < period + 1:
        return 50.0
    
    try:
        deltas = np.diff(closes)
        gains = np.where(deltas > 0, deltas, 0)
        losses = np.where(deltas < 0, -deltas, 0)
        
        # Wilder's smoothing: seed with SMA, then apply exponential smoothing
        avg_gain = np.mean(gains[:period])
        avg_loss = np.mean(losses[:period])
        for i in range(period, len(gains)):
            avg_gain = (avg_gain * (period - 1) + gains[i]) / period
            avg_loss = (avg_loss * (period - 1) + losses[i]) / period
        
        if avg_loss == 0:
            return 100.0 if avg_gain > 0 else 50.0
        
        rs = avg_gain / avg_loss
        rsi = 100.0 - (100.0 / (1.0 + rs))
        return float(rsi)
    except Exception:
        return 50.0


def calculate_macd(closes: np.ndarray) -> Tuple[float, float, float]:
    """Calculate MACD: (line, signal, histogram)"""
    if len(closes) < 26:
        return 0.0, 0.0, 0.0
    
    try:
        closes = np.asarray(closes, dtype=float)
        ema12 = calculate_ema_series(closes, 12)
        ema26 = calculate_ema_series(closes, 26)
        macd_series = ema12 - ema26
        signal_series = calculate_ema_series(macd_series, 9)
        macd_line = macd_series[-1]
        macd_signal = signal_series[-1]
        histogram = macd_line - macd_signal

        return float(macd_line), float(macd_signal), float(histogram)
    except Exception:
        return 0.0, 0.0, 0.0


def check_breakout_or_retest(
    closes: np.ndarray, highs: np.ndarray, lows: np.ndarray, ema20: float, side: str, atr: float
) -> bool:
    """
    Check if price did breakout or retest EMA20.

    LONG: Close > EMA20 with recent higher high or consolidation + retest
    SHORT: Close < EMA20 with recent lower low or consolidation + retest
    """
    if len(closes) < 3 or atr <= 0:
        return False

    last_close = closes[-1]
    recent_high = max(closes[-3:])
    recent_low = min(closes[-3:])

    if side == "LONG":
        # Price above EMA, testing or breaking above
        return last_close > ema20 or (last_close >= ema20 * 0.995 and recent_high > ema20)
    else:  # SHORT
        return last_close < ema20 or (last_close <= ema20 * 1.005 and recent_low < ema20)


def check_bb_exit_reentry(
    closes: np.ndarray, period: int = 20, std_dev: float = 2.0
) -> Dict[str, bool]:
    """
    For SIDEWAYS: check if price exited BB and came back in.

    Returns:
        "exited_upper": price crossed above upper band
        "exited_lower": price crossed below lower band
        "returned_inside": last close is inside bands
    """
    if len(closes) < period + 1:
        return {"exited_upper": False, "exited_lower": False, "returned_inside": False}

    recent = closes[-period:]
    middle = np.mean(recent)
    std = np.std(recent)
    upper = middle + std * std_dev
    lower = middle - std * std_dev

    last_close = closes[-1]
    lookback = max(1, min(5, len(closes) - period))

    exited_upper = any(closes[-(i + 1)] > upper for i in range(1, lookback + 1))
    exited_lower = any(closes[-(i + 1)] < lower for i in range(1, lookback + 1))
    returned = lower <= last_close <= upper

    return {
        "exited_upper": exited_upper,
        "exited_lower": exited_lower,
        "returned_inside": returned,
    }


@dataclass
class SignalContext:
    """Context for signal generation and scoring"""
    regime: str  # TREND_BULL, TREND_BEAR, SIDEWAYS, NEUTRAL
    structure: str  # BULLISH, BEARISH, NONE
    side: str  # LONG, SHORT
    price: float
    atr: float
    adx: float
    rvol: float  # Relative Volume
    ema20: float
    ema50: float
    rsi: float
    macd_hist: float
    bb_exited: bool
    bb_inside: bool
    bos: bool
    choch: bool
    bos_last_3_candles: bool
    breakout_or_retest: bool
    funding_rate: float = 0.0  # -0.05 to +0.05 is neutral
    oi_change: Optional[float] = None  # Growth rate
    llm_confidence: float = 0.0


@dataclass
class SignalScore:
    """Score breakdown"""
    base: int = 0
    bonus_strong: int = 0
    bonus_medium: int = 0
    bonus_weak: int = 0
    penalty: int = 0
    total: int = 0
    reasons: List[str] = field(default_factory=list)

    def add_reason(self, reason: str, points: int):
        self.reasons.append(f"{reason} ({points:+d})")


def compute_entry_score(ctx: SignalContext) -> SignalScore:
    """
    Compute entry score following v3.3-final hierarchy:

    BASE: +40 (if entry conditions met)
    STRONG (+15 each, no stack):
      - RVOL > 2.0: +15
      - RVOL > 1.5: +15 (if no >2.0)
      - BOS/ChoCh last 3 candles: +15
      - breakout + retest confirmed: +15

    MEDIUM:
      - structure HH/HL or LL/LH: +10
      - RSI in valid zone (45-65 trend / <35 or >65 range): +7

    WEAK:
      - MACD histogram in direction: +5
      - Funding neutral (-0.05 < f < +0.05): +5
      - OI growing in direction: +5
      - LLM confidence > 0.65: +5

    PENALTIES:
      - RVOL < 0.7 average: -15
      - Spread > 0.05%: -10
      - Wick against position > 0.5 ATR: -10
      - ATR < 0.15%: -10

    RULES:
      - score >= 70 → ENTRY
      - score < 70 → SKIP
    """
    score = SignalScore()

    # BASE: +40 if basic entry condition met
    entry_valid = False
    if ctx.regime == "NEUTRAL":
        pass  # No trading in NEUTRAL
    elif ctx.regime.startswith("TREND"):
        # TREND: EMA20 > EMA50 + retest (primary) OR fresh BOS in trend direction (alternative)
        if ctx.side == "LONG":
            if (ctx.ema20 > ctx.ema50 and ctx.breakout_or_retest) or ctx.bos_last_3_candles:
                entry_valid = True
        else:  # SHORT
            if (ctx.ema20 < ctx.ema50 and ctx.breakout_or_retest) or ctx.bos_last_3_candles:
                entry_valid = True
    elif ctx.regime == "SIDEWAYS":
        # SIDEWAYS: price exited BB and closed back inside
        if ctx.bb_exited and ctx.bb_inside:
            entry_valid = True

    if entry_valid:
        score.base = 40
        score.add_reason("Base entry condition", 40)
    else:
        return score  # No base, score will be < 70

    # STRONG BONUSES (+15 each, don't stack with each other)
    strong_bonuses_active = []

    if ctx.rvol > 2.0:
        strong_bonuses_active.append("RVOL > 2.0")
    elif ctx.rvol > 1.5:
        strong_bonuses_active.append("RVOL > 1.5")

    if ctx.bos_last_3_candles:
        strong_bonuses_active.append("BOS/ChoCh last 3")

    if ctx.breakout_or_retest:
        strong_bonuses_active.append("Breakout + Retest")

    # Add strong bonuses (max 2 of them: RVOL + one other, or all if different)
    for reason in strong_bonuses_active[:2]:
        score.bonus_strong += 15
        score.add_reason(f"{reason}", 15)

    # MEDIUM BONUSES
    if ctx.structure in ("BULLISH", "BEARISH"):
        score.bonus_medium += 10
        score.add_reason("Structure confirmed", 10)

    # RSI in valid zone
    if ctx.regime.startswith("TREND"):
        # TREND: RSI 45-65
        if 45 <= ctx.rsi <= 65:
            score.bonus_medium += 7
            score.add_reason("RSI in trend zone", 7)
    elif ctx.regime == "SIDEWAYS":
        # SIDEWAYS: RSI <35 or >65 (extremes)
        if ctx.rsi < 35 or ctx.rsi > 65:
            score.bonus_medium += 7
            score.add_reason("RSI extreme for range", 7)

    # WEAK BONUSES
    if ctx.macd_hist > 0 and ctx.side == "LONG":
        score.bonus_weak += 5
        score.add_reason("MACD bullish", 5)
    elif ctx.macd_hist < 0 and ctx.side == "SHORT":
        score.bonus_weak += 5
        score.add_reason("MACD bearish", 5)

    if -0.05 < ctx.funding_rate < 0.05:
        score.bonus_weak += 5
        score.add_reason("Funding neutral", 5)

    if ctx.oi_change is not None:
        if ctx.oi_change > 0 and ctx.side == "LONG":
            score.bonus_weak += 5
            score.add_reason("OI growing (LONG)", 5)
        elif ctx.oi_change < 0 and ctx.side == "SHORT":
            score.bonus_weak += 5
            score.add_reason("OI decreasing (SHORT)", 5)

    if ctx.llm_confidence > 0.65:
        score.bonus_weak += 5
        score.add_reason("LLM high confidence", 5)

    # PENALTIES
    if ctx.rvol < 0.7:
        score.penalty -= 15
        score.add_reason("RVOL too low", -15)

    # Other penalties would need market data (spread, wick, etc.)
    # Simplified here: ATR check
    if ctx.atr <= 0 or (ctx.price > 0 and ctx.atr / ctx.price < 0.0015):
        score.penalty -= 10
        score.add_reason("ATR too low (activity)", -10)

    # Calculate total
    score.total = score.base + score.bonus_strong + score.bonus_medium + score.bonus_weak + score.penalty
    score.total = max(0, score.total)  # Never below 0

    return score


def validate_entry_frequency(
    symbol: str, last_entry_time: Dict[str, float], cooldown_minutes: int = 15
) -> bool:
    """
    Check if symbol can enter: max 1 entry per 3 candles (15 minutes for 5m).
    """
    import time
    now = time.time()
    cooldown_sec = cooldown_minutes * 60
    
    if symbol not in last_entry_time:
        return True
    
    return now - last_entry_time[symbol] > cooldown_sec
