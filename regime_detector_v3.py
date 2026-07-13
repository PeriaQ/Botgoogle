#!/usr/bin/env python3
"""
Regime Detector v3 — ADAPTIVE MOMENTUM–REVERSION v3.3-final

Implements market regime detection with BOS/ChoCh validation
for TREND/SIDEWAYS/NEUTRAL classification.
"""

import numpy as np
from dataclasses import dataclass
from typing import Optional, Tuple, List, Dict


@dataclass
class SwingPoint:
    index: int
    price: float
    kind: str  # "high" or "low"
    volume: float


@dataclass
class RegimeResult:
    regime: str  # "TREND_BULL", "TREND_BEAR", "SIDEWAYS", "NEUTRAL"
    bos: bool = False
    choch: bool = False
    bos_direction: Optional[str] = None  # "BULL" or "BEAR"
    choch_direction: Optional[str] = None
    structure: str = "NONE"  # "BULLISH", "BEARISH", "NONE"
    adx: float = 0.0
    score_bonus: int = 0
    reason: str = ""
    swing_highs: List[SwingPoint] = None
    swing_lows: List[SwingPoint] = None
    prev_swing_high: float = 0.0
    prev_swing_low: float = 0.0
    last_bos_price: float = 0.0
    bb_width: float = 0.0
    bb_width_pct: float = 0.0

    def __post_init__(self):
        if self.swing_highs is None:
            self.swing_highs = []
        if self.swing_lows is None:
            self.swing_lows = []


def calculate_adx(highs: np.ndarray, lows: np.ndarray, closes: np.ndarray, period: int = 14) -> float:
    """Calculate ADX(14)"""
    if len(closes) < period + 1:
        return 0.0
    
    try:
        # Calculate True Range
        tr1 = highs - lows
        tr2 = np.abs(highs - np.roll(closes, 1))
        tr3 = np.abs(lows - np.roll(closes, 1))
        tr = np.maximum(tr1, np.maximum(tr2, tr3))
        tr = tr[1:]  # Remove first NaN
        
        # Calculate +DM and -DM
        up = highs - np.roll(highs, 1)
        down = np.roll(lows, 1) - lows
        up = up[1:]
        down = down[1:]
        
        plus_dm = np.where((up > down) & (up > 0), up, 0)
        minus_dm = np.where((down > up) & (down > 0), down, 0)
        
        # Smooth over period
        atr = np.convolve(tr, np.ones(period) / period, mode='valid')
        plus_di = 100 * np.convolve(plus_dm, np.ones(period) / period, mode='valid') / atr if len(atr) > 0 else np.array([0])
        minus_di = 100 * np.convolve(minus_dm, np.ones(period) / period, mode='valid') / atr if len(atr) > 0 else np.array([0])
        
        di_diff = np.abs(plus_di - minus_di)
        di_sum = plus_di + minus_di
        
        # Smooth DI difference to get ADX
        di_ratio = np.divide(di_diff, di_sum, where=(di_sum != 0), out=np.zeros_like(di_sum))
        adx_raw = 100 * np.convolve(di_ratio, np.ones(period) / period, mode='valid')
        
        if len(adx_raw) > 0:
            return float(adx_raw[-1])
        return 0.0
    except Exception:
        return 0.0


def calculate_bollinger_bands(closes: np.ndarray, period: int = 20, std_dev: float = 2.0) -> Tuple[float, float, float]:
    """
    Calculate Bollinger Bands upper, middle, lower for last candle.
    Returns: (upper, middle, lower)
    """
    if len(closes) < period:
        return 0.0, 0.0, 0.0
    
    recent = closes[-period:]
    middle = float(np.mean(recent))
    std = float(np.std(recent))
    upper = middle + std * std_dev
    lower = middle - std * std_dev
    
    return upper, middle, lower


def calculate_bb_width_pct(closes: np.ndarray, lookback: int = 50, period: int = 20, std_dev: float = 2.0) -> Tuple[float, float]:
    """
    Calculate current BB width and its percentile over lookback period.
    Returns: (current_bb_width, width_percentile_0_to_1)
    """
    if len(closes) < lookback + period:
        return 0.0, 0.5
    
    widths = []
    for i in range(lookback):
        idx_start = len(closes) - lookback - period + i
        idx_end = idx_start + period
        if idx_end <= len(closes):
            recent = closes[idx_start:idx_end]
            middle = np.mean(recent)
            std = np.std(recent)
            upper = middle + std * std_dev
            lower = middle - std * std_dev
            width = upper - lower
            widths.append(width)
    
    if not widths:
        return 0.0, 0.5
    
    current_width = widths[-1]
    # Percentile: how many are below current?
    below = sum(1 for w in widths if w < current_width)
    percentile = below / len(widths) if widths else 0.5
    
    return current_width, percentile


class RegimeDetector:
    """
    v3.3-final regime detector for ADAPTIVE MOMENTUM–REVERSION
    """

    def __init__(self):
        self.last_bos_index = None
        self.last_regime = "NEUTRAL"
        self.regime_hold = 0
        self.adx_below_18_count = 0
        self.state = "NEUTRAL"

    def _calculate_ema(self, prices: np.ndarray, period: int) -> float:
        if len(prices) < period:
            return prices[-1] if len(prices) > 0 else 0.0
        alpha = 2 / (period + 1)
        ema = prices[0]
        for p in prices[1:]:
            ema = alpha * p + (1 - alpha) * ema
        return float(ema)

    def detect(self, candles: List[Dict], timeframe: str = "15m") -> RegimeResult:
        """
        Detect market regime from candle data.

        Args:
            candles: List of candles with keys: "high", "low", "close", "volume", "open"
            timeframe: "5m", "15m", etc. (for logging)

        Returns:
            RegimeResult with regime, BOS/ChoCh flags, structure, ADX, etc.
        """
        if len(candles) < 50:
            return RegimeResult("NEUTRAL", reason="Not enough data")

        highs = np.array([c["high"] for c in candles])
        lows = np.array([c["low"] for c in candles])
        closes = np.array([c["close"] for c in candles])
        volumes = np.array([c["volume"] for c in candles])
        opens = np.array([c.get("open", c["close"]) for c in candles])

        # Calculate technical indicators
        adx = calculate_adx(highs, lows, closes, period=14)
        bb_upper, bb_middle, bb_lower = calculate_bollinger_bands(closes, period=20, std_dev=2.0)
        bb_width, bb_width_pct = calculate_bb_width_pct(closes, lookback=50, period=20, std_dev=2.0)
        ema20 = self._calculate_ema(closes, 20)
        ema50 = self._calculate_ema(closes, 50)

        # Find swings
        sh, sl = self._swings(highs, lows, volumes, n=5)
        structure = self._structure(sh, sl)

        # BOS detection with validation
        bos, bos_dir, bos_idx, last_bos_price = self._bos_validated(
            closes, opens, volumes, highs, lows, sh, sl
        )

        # ChoCh detection
        choch, choch_dir = self._choch(closes, sh, sl, structure)

        # --- STATEFUL HYSTERESIS RULES ---
        bonus = 0
        reason = ""

        # 1. Exit/Transition out of Trend state
        if self.state == "TREND_BULL":
            ema_cross_under = ema20 < ema50
            reverse_bos = (bos_dir == "BEAR" or choch_dir == "BEAR")
            if adx < 18:
                self.adx_below_18_count += 1
            else:
                self.adx_below_18_count = 0
            
            trend_died_adx = self.adx_below_18_count >= 5
            if ema_cross_under or reverse_bos or trend_died_adx:
                self.state = "NEUTRAL"
                self.adx_below_18_count = 0
                reason = "Exit Trend Bull: Cross/Reverse BOS/ADX<18"

        elif self.state == "TREND_BEAR":
            ema_cross_over = ema20 > ema50
            reverse_bos = (bos_dir == "BULL" or choch_dir == "BULL")
            if adx < 18:
                self.adx_below_18_count += 1
            else:
                self.adx_below_18_count = 0
            
            trend_died_adx = self.adx_below_18_count >= 5
            if ema_cross_over or reverse_bos or trend_died_adx:
                self.state = "NEUTRAL"
                self.adx_below_18_count = 0
                reason = "Exit Trend Bear: Cross/Reverse BOS/ADX<18"

        # 2. Enter Trend state (if not already trending)
        if self.state in ("NEUTRAL", "SIDEWAYS"):
            bull_signal = (bos_dir == "BULL" or choch_dir == "BULL") and ema20 > ema50 and adx > 22
            bear_signal = (bos_dir == "BEAR" or choch_dir == "BEAR") and ema20 < ema50 and adx > 22
            
            if bull_signal:
                self.state = "TREND_BULL"
                self.adx_below_18_count = 0
                bonus = 15
                reason = "Bull Breakout: BOS/ChoCh + ADX>22 + EMA bullish"
            elif bear_signal:
                self.state = "TREND_BEAR"
                self.adx_below_18_count = 0
                bonus = 15
                reason = "Bear Breakout: BOS/ChoCh + ADX>22 + EMA bearish"

        # 3. Enter Sideways state (if Neutral and volatility low)
        if self.state == "NEUTRAL":
            if adx < 20 and bb_width_pct < 0.30:
                self.state = "SIDEWAYS"
                reason = "No BOS + ADX<20 + BB narrow"

        regime = self.state
        self.last_regime = regime

        # Build result
        result = RegimeResult(
            regime=regime,
            bos=bos,
            choch=choch,
            bos_direction=bos_dir,
            choch_direction=choch_dir,
            structure=structure,
            adx=round(adx, 2),
            score_bonus=bonus,
            reason=reason,
            swing_highs=sh,
            swing_lows=sl,
            prev_swing_high=sh[-1].price if sh else 0.0,
            prev_swing_low=sl[-1].price if sl else 0.0,
            last_bos_price=last_bos_price,
            bb_width=round(bb_width, 8),
            bb_width_pct=round(bb_width_pct, 3),
        )

        return result

    def _swings(
        self, highs: np.ndarray, lows: np.ndarray, volumes: np.ndarray, n: int = 5
    ) -> Tuple[List[SwingPoint], List[SwingPoint]]:
        """
        Find swing highs and lows: local extremes with n neighbors on each side.
        """
        sh, sl = [], []
        for i in range(n, len(highs) - n):
            if highs[i] == max(highs[i - n : i + n + 1]):
                sh.append(SwingPoint(i, float(highs[i]), "high", float(volumes[i])))
            if lows[i] == min(lows[i - n : i + n + 1]):
                sl.append(SwingPoint(i, float(lows[i]), "low", float(volumes[i])))
        return sh, sl

    def _structure(self, sh: List[SwingPoint], sl: List[SwingPoint]) -> str:
        """
        Determine market structure: BULLISH (HH/HL), BEARISH (LL/LH), or NONE.
        """
        if len(sh) < 2 or len(sl) < 2:
            return "NONE"
        
        hh = sh[-1].price > sh[-2].price
        hl = sl[-1].price > sl[-2].price
        ll = sl[-1].price < sl[-2].price
        lh = sh[-1].price < sh[-2].price

        if hh and hl:
            return "BULLISH"
        elif ll and lh:
            return "BEARISH"
        return "NONE"

    def _bos_validated(
        self,
        closes: np.ndarray,
        opens: np.ndarray,
        volumes: np.ndarray,
        highs: np.ndarray,
        lows: np.ndarray,
        sh: List[SwingPoint],
        sl: List[SwingPoint],
    ) -> Tuple[bool, Optional[str], Optional[int], float]:
        """
        BOS (Break of Structure) with 3-part validation:
        1. Close above/below swing level
        2. Volume > 1.2x average
        3. Next candle does NOT fully reverse (no engulfing)
        """
        avg_vol = float(np.mean(volumes[-20:])) if len(volumes) >= 20 else float(np.mean(volumes))
        
        if len(closes) < 2:
            return False, None, None, 0.0

        last_close = closes[-1]
        
        # Check for BULL BOS
        if sh:
            swing_high = sh[-1].price
            if last_close > swing_high:
                vol_check = volumes[-1] > avg_vol * 1.2
                # Check next candle (current -1) doesn't fully reverse
                if len(closes) >= 2:
                    prev_close = closes[-2]
                    no_engulfing = not (opens[-1] > swing_high and closes[-1] < swing_high)
                    if vol_check and no_engulfing:
                        return True, "BULL", len(closes) - 1, swing_high
        
        # Check for BEAR BOS
        if sl:
            swing_low = sl[-1].price
            if last_close < swing_low:
                vol_check = volumes[-1] > avg_vol * 1.2
                if len(closes) >= 2:
                    prev_close = closes[-2]
                    no_engulfing = not (opens[-1] < swing_low and closes[-1] > swing_low)
                    if vol_check and no_engulfing:
                        return True, "BEAR", len(closes) - 1, swing_low

        return False, None, None, 0.0

    def _choch(
        self, closes: np.ndarray, sh: List[SwingPoint], sl: List[SwingPoint], structure: str
    ) -> Tuple[bool, Optional[str]]:
        """
        ChoCh (Change of Character): first BOS in opposite direction after structure change.
        """
        if len(closes) < 2:
            return False, None

        last_close = closes[-1]
        
        # ChoCh LONG: structure was bearish, now break above previous swing high
        if structure == "BEARISH" and sh:
            if last_close > sh[-1].price:
                return True, "BULL"
        
        # ChoCh SHORT: structure was bullish, now break below previous swing low
        if structure == "BULLISH" and sl:
            if last_close < sl[-1].price:
                return True, "BEAR"

        return False, None


def get_regime(symbol: str, candles: List[Dict], timeframe: str = "15m") -> RegimeResult:
    """
    Module-level function to get regime for a symbol.
    Uses internal cache to avoid recreating detector every time.
    """
    if not hasattr(get_regime, "cache"):
        get_regime.cache = {}
    
    cache_key = f"{symbol}:{timeframe}"
    if cache_key not in get_regime.cache:
        get_regime.cache[cache_key] = RegimeDetector()
    
    return get_regime.cache[cache_key].detect(candles, timeframe)
