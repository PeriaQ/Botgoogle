#!/usr/bin/env python3
"""
Exit Logic v3.3-final — TP/SL Management & Position Tracking

Implements:
- Multi-level Take Profit (TP1/TP2/TP3)
- Stop Loss placement (Swing or ATR-based)
- Time exit (100 minutes = 20 candles of 5m)
- Force exit conditions
"""

import logging
from dataclasses import dataclass, field
from typing import Dict, Optional, List
from enum import Enum
import time

logger = logging.getLogger("exit_logic")


class PositionPhase(Enum):
    """Track which TP level we're at"""
    INITIAL = 0
    TP1_CLOSED = 1
    TP2_CLOSED = 2
    TP3_TRAILING = 3
    CLOSED = 4


@dataclass
class TakeProfitLevel:
    """Single TP level definition"""
    distance_atr: float  # Distance in ATR units from entry
    close_pct: float    # Percentage of position to close (0.25, 0.5, etc.)
    adjust_sl_to_be: bool  # Move SL to breakeven when hit


@dataclass
class ExitLevels:
    """Complete exit setup for a position"""
    entry_price: float
    entry_time: int  # Unix timestamp
    atr: float
    side: str  # LONG or SHORT
    regime: str  # TREND_BULL, TREND_BEAR, SIDEWAYS, etc.
    swing_low: Optional[float] = None
    swing_high: Optional[float] = None

    # Exit levels
    tp1: float = 0.0
    tp2: float = 0.0
    tp3: float = 0.0
    initial_sl: float = 0.0
    current_sl: float = 0.0
    sl_at_be: bool = False

    # Tracking
    phase: PositionPhase = PositionPhase.INITIAL
    tp1_closed_amount: float = 0.0
    tp2_closed_amount: float = 0.0
    highest_price: float = 0.0  # For trailing stop
    lowest_price: float = 0.0

    # Metadata
    position_id: str = ""

    def __post_init__(self):
        self.current_sl = self.initial_sl
        self.highest_price = self.entry_price if self.side == "LONG" else self.entry_price
        self.lowest_price = self.entry_price if self.side == "SHORT" else self.entry_price


def calculate_exit_levels(
    entry_price: float,
    atr: float,
    side: str,
    regime: str,
    swing_low: Optional[float] = None,
    swing_high: Optional[float] = None,
) -> ExitLevels:
    """
    Calculate TP and SL levels per v3.3-final spec.

    TP levels (all sides):
      - TP1: 1.5 × ATR from entry, close 25-30%
      - TP2: 2.5 × ATR from entry, close 50%, move SL to BE
      - TP3: Trailing 0.8 × ATR on remaining

    SL (TREND):
      - Behind last Swing Low (LONG) or Swing High (SHORT)
      - OR 1.5 × ATR — whichever is FARTHER from price

    SL (SIDEWAYS):
      - Wick exiting BB + buffer 0.2 × ATR
      - Not fixed ATR (market makers do double wicks)
    """
    exit_levels = ExitLevels(
        entry_price=entry_price,
        entry_time=int(time.time()),
        atr=atr,
        side=side,
        regime=regime,
        swing_low=swing_low,
        swing_high=swing_high,
    )

    if atr <= 0:
        # Fallback if no ATR
        exit_levels.tp1 = entry_price + (entry_price * 0.015 if side == "LONG" else -entry_price * 0.015)
        exit_levels.tp2 = entry_price + (entry_price * 0.025 if side == "LONG" else -entry_price * 0.025)
        exit_levels.tp3 = exit_levels.tp2
        exit_levels.initial_sl = entry_price - (entry_price * 0.015 if side == "LONG" else -entry_price * 0.015)
        exit_levels.current_sl = exit_levels.initial_sl
        return exit_levels

    import os
    tp_mult = float(os.getenv("ATR_TP_MULT", "5.0"))
    sl_mult = float(os.getenv("ATR_SL_MULT", "1.5"))
    
    tp1_mult = max(1.5, tp_mult * 0.5)
    tp2_mult = tp_mult

    # --- TAKE PROFIT ---
    if side == "LONG":
        exit_levels.tp1 = entry_price + tp1_mult * atr
        exit_levels.tp2 = entry_price + tp2_mult * atr
        exit_levels.tp3 = exit_levels.tp2 + 0.8 * atr  # Trailing starts from TP2 level
    else:  # SHORT
        exit_levels.tp1 = entry_price - tp1_mult * atr
        exit_levels.tp2 = entry_price - tp2_mult * atr
        exit_levels.tp3 = exit_levels.tp2 - 0.8 * atr

    # --- STOP LOSS ---
    # MM Trap Bypass: Always use Swing Levels if available, with 0.5 ATR margin
    if side == "LONG":
        swing_based = swing_low - 0.5 * atr if swing_low and swing_low > 0 else entry_price - sl_mult * atr
        atr_based = entry_price - sl_mult * atr
        # Farther = lower (worst for us)
        exit_levels.initial_sl = min(swing_based, atr_based)
    else:  # SHORT
        swing_based = swing_high + 0.5 * atr if swing_high and swing_high > 0 else entry_price + sl_mult * atr
        atr_based = entry_price + sl_mult * atr
        # Farther = higher (worst for us)
        exit_levels.initial_sl = max(swing_based, atr_based)

    # --- MIN STOP LOSS FLOOR ---
    import os
    min_sl_pct = float(os.getenv("MIN_SL_PCT", "0.005"))
    min_sl_dist = entry_price * min_sl_pct
    sl_dist = abs(entry_price - exit_levels.initial_sl)
    if sl_dist < min_sl_dist:
        exit_levels.initial_sl = entry_price - min_sl_dist if side == "LONG" else entry_price + min_sl_dist
        sl_dist = min_sl_dist
        # Recalculate TP levels to preserve Risk-Reward ratio (target R:R = 2.0)
        target_tp_dist = max(2.5 * atr, sl_dist * 2.0)
        if side == "LONG":
            exit_levels.tp1 = entry_price + target_tp_dist * 0.6
            exit_levels.tp2 = entry_price + target_tp_dist
            exit_levels.tp3 = exit_levels.tp2 + 0.8 * atr
        else:
            exit_levels.tp1 = entry_price - target_tp_dist * 0.6
            exit_levels.tp2 = entry_price - target_tp_dist
            exit_levels.tp3 = exit_levels.tp2 - 0.8 * atr

    exit_levels.current_sl = exit_levels.initial_sl
    return exit_levels


def check_take_profit(
    current_price: float, exit_levels: ExitLevels
) -> Optional[Dict]:
    """
    Check if any TP level is hit. Return exit action or None.

    Returns:
        {"level": 1/2/3, "close_amount": float_fraction, "new_sl": float_or_None}
        or None if no TP hit
    """
    if exit_levels.phase == PositionPhase.CLOSED:
        return None

    if exit_levels.side == "LONG":
        # Check TP2 first (most restrictive)
        if current_price >= exit_levels.tp2 and exit_levels.phase in (PositionPhase.INITIAL, PositionPhase.TP1_CLOSED):
            if exit_levels.phase == PositionPhase.INITIAL:
                exit_levels.tp1_closed_amount = 0.0  # Skipped TP1
            exit_levels.phase = PositionPhase.TP2_CLOSED
            exit_levels.current_sl = exit_levels.entry_price  # Move to BE
            exit_levels.sl_at_be = True
            return {
                "level": 2,
                "close_pct": 0.5,
                "new_sl": exit_levels.entry_price,
                "reason": "TP2: close 50%, SL to BE"
            }

        # Check TP1
        elif current_price >= exit_levels.tp1 and exit_levels.phase == PositionPhase.INITIAL:
            exit_levels.phase = PositionPhase.TP1_CLOSED
            exit_levels.tp1_closed_amount = 0.275  # 25-30%
            return {
                "level": 1,
                "close_pct": 0.275,
                "new_sl": None,  # SL NOT moved to BE after TP1
                "reason": "TP1: close 27.5%"
            }

        # TP3 trailing (only after TP2)
        elif exit_levels.phase == PositionPhase.TP2_CLOSED:
            if current_price > exit_levels.highest_price:
                exit_levels.highest_price = current_price
                # Trailing 0.8 × ATR
                new_trail = current_price - 0.8 * exit_levels.atr
                if new_trail > exit_levels.current_sl:
                    exit_levels.current_sl = new_trail

    else:  # SHORT
        # Check TP2 first
        if current_price <= exit_levels.tp2 and exit_levels.phase in (PositionPhase.INITIAL, PositionPhase.TP1_CLOSED):
            if exit_levels.phase == PositionPhase.INITIAL:
                exit_levels.tp1_closed_amount = 0.0
            exit_levels.phase = PositionPhase.TP2_CLOSED
            exit_levels.current_sl = exit_levels.entry_price  # Move to BE
            exit_levels.sl_at_be = True
            return {
                "level": 2,
                "close_pct": 0.5,
                "new_sl": exit_levels.entry_price,
                "reason": "TP2: close 50%, SL to BE"
            }

        # Check TP1
        elif current_price <= exit_levels.tp1 and exit_levels.phase == PositionPhase.INITIAL:
            exit_levels.phase = PositionPhase.TP1_CLOSED
            exit_levels.tp1_closed_amount = 0.275
            return {
                "level": 1,
                "close_pct": 0.275,
                "new_sl": None,
                "reason": "TP1: close 27.5%"
            }

        # TP3 trailing
        elif exit_levels.phase == PositionPhase.TP2_CLOSED:
            if current_price < exit_levels.lowest_price:
                exit_levels.lowest_price = current_price
                # Trailing 0.8 × ATR
                new_trail = current_price + 0.8 * exit_levels.atr
                if new_trail < exit_levels.current_sl:
                    exit_levels.current_sl = new_trail

    return None


def check_stop_loss(current_price: float, exit_levels: ExitLevels) -> bool:
    """Check if SL is hit"""
    if exit_levels.side == "LONG":
        return current_price <= exit_levels.current_sl
    else:  # SHORT
        return current_price >= exit_levels.current_sl


def check_time_exit(exit_levels: ExitLevels) -> bool:
    """
    Check if position should be time-exited.
    100 minutes = 20 candles of 5m (fixed, not range).
    """
    elapsed_seconds = int(time.time()) - exit_levels.entry_time
    elapsed_minutes = elapsed_seconds / 60.0
    return elapsed_minutes >= 100.0


def check_force_exit_conditions(
    current_price: float,
    exit_levels: ExitLevels,
    candle_high: float,
    candle_low: float,
    candle_open: float,
    candle_close: float,
) -> Optional[str]:
    """
    Check force exit conditions:
    1. Structure broke opposite direction (new ChoCh against)
    2. Stop Hunt detector: sweep with volume > 2x average
    3. ATR exploded > 2x from entry
    4. Position "hanging": no movement and time exit not working

    Returns: reason string if force exit, None otherwise
    """
    # TODO: Implement when we have more context
    # For now, just check time exit
    if check_time_exit(exit_levels):
        return "TIME_EXIT"

    return None


def get_position_status(exit_levels: ExitLevels) -> Dict:
    """Get current position status for display/logging"""
    return {
        "phase": exit_levels.phase.name,
        "entry_price": round(exit_levels.entry_price, 4),
        "tp1": round(exit_levels.tp1, 4),
        "tp2": round(exit_levels.tp2, 4),
        "tp3": round(exit_levels.tp3, 4),
        "initial_sl": round(exit_levels.initial_sl, 4),
        "current_sl": round(exit_levels.current_sl, 4),
        "tp1_closed": round(exit_levels.tp1_closed_amount * 100, 1),
        "tp2_closed": round(exit_levels.phase.value >= PositionPhase.TP2_CLOSED.value and 50 or 0),
        "time_elapsed_min": (int(time.time()) - exit_levels.entry_time) / 60.0,
    }
