#!/usr/bin/env python3
"""
Position & Risk Manager v3.3-final

Implements:
- Position limit tracking (TREND vs SIDEWAYS)
- Risk-per-trade scaling (0.3% / 0.5% / 0.7% based on score)
- Loss streak tracking and recovery
- Daily stop-loss
- Equity filter (WR of last 10 trades)
"""

import logging
import os
from typing import Dict, List, Optional
from dataclasses import dataclass, field
import time

logger = logging.getLogger("risk_mgr")

MAX_TREND_ALT_POSITIONS = int(os.getenv("AMR_MAX_TREND_ALT_POSITIONS", "3"))
MAX_SAME_DIRECTION_POSITIONS = int(os.getenv("AMR_MAX_SAME_DIRECTION_POSITIONS", "2"))


@dataclass
class RiskState:
    """Track current risk state"""
    deposit_usd: float
    daily_pnl: float = 0.0
    consecutive_losses: int = 0
    last_loss_time: float = 0.0
    loss_pause_until: float = 0.0
    current_risk_multiplier: float = 1.0

    # Equity filter: track last 10 trades
    trade_history: List[Dict] = field(default_factory=list)  # Holds win/loss data
    recent_win_rate: float = 0.5

    # Daily stats
    trades_today: int = 0
    wins_today: int = 0


class PositionManager:
    """Manage position limits and validation"""

    def __init__(self):
        self.positions: Dict[str, Dict] = {}  # symbol -> position data
        self.regime_mode: str = "NEUTRAL"  # TREND_BULL, TREND_BEAR, SIDEWAYS, NEUTRAL
        self.loss_cooldowns: Dict[str, float] = {}  # symbol -> cooldown until

    def set_regime(self, regime: str):
        """Update current regime (affects position limits)"""
        self.regime_mode = regime

    def _positions_view(self, positions: Optional[Dict[str, Dict]] = None) -> Dict[str, Dict]:
        return positions if positions is not None else self.positions

    def get_position_count_by_direction(self, direction: str, positions: Optional[Dict[str, Dict]] = None) -> int:
        """Count open positions in direction (LONG or SHORT)"""
        count = 0
        for pos in self._positions_view(positions).values():
            if pos.get("side") == direction and not pos.get("closed"):
                count += 1
        return count

    def get_position_count_alts_only(self, positions: Optional[Dict[str, Dict]] = None) -> int:
        """Count open positions in alt coins (not BTC/ETH)"""
        count = 0
        for symbol, pos in self._positions_view(positions).items():
            if not pos.get("closed"):
                base = symbol.split("/")[0].upper()
                if base not in ("BTC", "ETH"):
                    count += 1
        return count

    def get_position_count_in_group(self, group: List[str], positions: Optional[Dict[str, Dict]] = None) -> int:
        """Count positions in a specific coin group"""
        count = 0
        for symbol, pos in self._positions_view(positions).items():
            if not pos.get("closed"):
                base = symbol.split("/")[0].upper()
                for coin in group:
                    if base == coin.upper():
                        count += 1
                        break
        return count

    def get_total_open_positions(self, positions: Optional[Dict[str, Dict]] = None) -> int:
        """Total open positions"""
        return sum(1 for p in self._positions_view(positions).values() if not p.get("closed"))

    def can_open_position(
        self,
        symbol: str,
        side: str,
        regime: str,
        positions: Optional[Dict[str, Dict]] = None,
        max_positions: int = 4,
    ) -> tuple[bool, Optional[str]]:
        """
        Check if we can open a new position based on limits.

        Returns: (allowed, reason_if_not)
        """
        if symbol in self.loss_cooldowns:
            if time.time() < self.loss_cooldowns[symbol]:
                return False, f"Loss cooldown active"

        # Global: max positions from argument
        positions_view = self._positions_view(positions)

        if self.get_total_open_positions(positions_view) >= max_positions:
            return False, f"Max {max_positions} total positions open"

        if self.get_position_count_by_direction(side, positions_view) >= MAX_SAME_DIRECTION_POSITIONS:
            return False, f"Max {MAX_SAME_DIRECTION_POSITIONS} {side} positions"

        base = symbol.split("/")[0].upper()

        # TREND mode
        if regime.startswith("TREND"):
            # Limit total alt exposure in trend mode (BTC/ETH can be added separately).
            if base not in ("BTC", "ETH"):
                if self.get_position_count_alts_only(positions_view) >= MAX_TREND_ALT_POSITIONS:
                    return False, f"Max {MAX_TREND_ALT_POSITIONS} alt positions in TREND"

        # SIDEWAYS mode
        elif regime == "SIDEWAYS":
            # Max 2 in group (BTC, ETH, SOL, BNB, LINK, AVAX)
            group = ["BTC", "ETH", "SOL", "BNB", "LINK", "AVAX"]
            if base in group:
                if self.get_position_count_in_group(group, positions_view) >= 2:
                    return False, "Max 2 in SIDEWAYS group"

        # All checks passed
        return True, None

    def mark_loss(self, symbol: str, cooldown_sec: int = 7200):
        """Mark a loss and set cooldown"""
        self.loss_cooldowns[symbol] = time.time() + cooldown_sec

    def clear_loss_cooldown(self, symbol: str):
        """Clear loss cooldown (e.g., when trade exits profitably)"""
        self.loss_cooldowns.pop(symbol, None)


class RiskManager:
    """Calculate risk per trade based on score and equity state"""

    def __init__(self, deposit_usd: float):
        self.deposit_usd = deposit_usd
        self.risk_state = RiskState(deposit_usd=deposit_usd)

    def get_risk_per_trade(self, score: int, recent_wr: Optional[float] = None) -> float:
        """
        Calculate risk per trade as % of deposit.

        Score-based:
          - 70-79: 0.3%
          - 80-89: 0.5%
          - 90+: 0.7%

        Equity filter:
          - If WR of last 10 trades < 40%: × 0.5 multiplier
          - Keep reduced until WR >= 45%
        """
        # Base risk from score
        if score >= 90:
            risk_pct = 0.007
        elif score >= 80:
            risk_pct = 0.005
        else:
            risk_pct = 0.003

        # Apply equity filter multiplier
        if recent_wr is not None and recent_wr < 0.40:
            risk_pct *= 0.5
            self.risk_state.current_risk_multiplier = 0.5
        else:
            self.risk_state.current_risk_multiplier = 1.0

        # Loss streak: apply first trade recovery
        if self.risk_state.consecutive_losses >= 3:
            if time.time() < self.risk_state.loss_pause_until + 60:  # Within 1 min after pause
                risk_pct = 0.002  # First trade after pause: 0.2%

        return risk_pct

    def check_daily_stop(self) -> bool:
        """Check if the shared daily loss limit is hit."""
        daily_loss_limit = float(os.getenv("DAILY_LOSS_LIMIT", "0") or 0)
        if daily_loss_limit <= 0:
            daily_loss_limit = self.deposit_usd * 0.02
        return self.risk_state.daily_pnl <= -abs(daily_loss_limit)

    def record_trade_result(self, pnl: float, amount: float):
        """Record a realized trade result"""
        self.risk_state.daily_pnl += pnl
        self.risk_state.trades_today += 1

        # Update history
        trade_entry = {
            "pnl": pnl,
            "amount": amount,
            "timestamp": time.time(),
            "is_win": pnl > 0,
        }
        self.risk_state.trade_history.append(trade_entry)

        # Keep only last 10
        if len(self.risk_state.trade_history) > 10:
            self.risk_state.trade_history = self.risk_state.trade_history[-10:]

        # Update WR
        if self.risk_state.trade_history:
            wins = sum(1 for t in self.risk_state.trade_history if t["is_win"])
            self.risk_state.recent_win_rate = wins / len(self.risk_state.trade_history)

        # Track loss streaks
        if pnl < 0:
            self.risk_state.consecutive_losses += 1
            self.risk_state.last_loss_time = time.time()

            # If 3 losses, trigger pause
            max_losses = int(os.getenv("AMR_MAX_CONSEC_LOSSES", "3"))
            pause_sec = int(float(os.getenv("AMR_LOSS_PAUSE_MIN", "30")) * 60)
            if self.risk_state.consecutive_losses >= max_losses:
                self.risk_state.loss_pause_until = time.time() + pause_sec
                logger.warning(
                    "🚫 LOSS_STREAK_PAUSE: %d consecutive losses, pausing %.1f min",
                    self.risk_state.consecutive_losses,
                    pause_sec / 60,
                )
        else:
            # Win: reset streak
            if self.risk_state.consecutive_losses > 0:
                logger.info("✅ LOSS_STREAK_RESET: %d streaks cleared", self.risk_state.consecutive_losses)
            self.risk_state.consecutive_losses = 0
            self.risk_state.loss_pause_until = 0.0

    def is_in_loss_pause(self) -> bool:
        """Check if in 30-min pause after 3 losses"""
        return time.time() < self.risk_state.loss_pause_until

    def reset_daily_stats(self):
        """Call at EOD or daily reset"""
        self.risk_state.daily_pnl = 0.0
        self.risk_state.trades_today = 0
        self.risk_state.wins_today = 0

    def get_status(self) -> Dict:
        """Get current risk status"""
        return {
            "deposit": round(self.risk_state.deposit_usd, 2),
            "daily_pnl": round(self.risk_state.daily_pnl, 2),
            "daily_pnl_pct": round(self.risk_state.daily_pnl / self.risk_state.deposit_usd * 100, 2),
            "consecutive_losses": self.risk_state.consecutive_losses,
            "recent_wr": round(self.risk_state.recent_win_rate * 100, 1),
            "trades_today": self.risk_state.trades_today,
            "in_loss_pause": self.is_in_loss_pause(),
            "risk_multiplier": self.risk_state.current_risk_multiplier,
        }
