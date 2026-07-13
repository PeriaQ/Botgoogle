#!/usr/bin/env python3
# Improved Regime Detector v2 (patched) + v3.3-final enhancements

import numpy as np
from dataclasses import dataclass, field
from typing import Optional, List

@dataclass
class SwingPoint:
    index: int
    price: float
    kind: str
    volume: float

@dataclass
class RegimeResult:
    regime: str
    bos: bool = False
    choch: bool = False
    bos_direction: Optional[str] = None
    choch_direction: Optional[str] = None
    structure: str = "NONE"
    adx: float = 0.0
    score_bonus: int = 0
    reason: str = ""
    swing_highs: List[SwingPoint] = field(default_factory=list)
    swing_lows: List[SwingPoint] = field(default_factory=list)
    prev_swing_high: float = 0.0
    prev_swing_low: float = 0.0
    last_bos_price: float = 0.0
    bb_width: float = 0.0
    bb_width_pct: float = 0.0

class RegimeDetector:

    def __init__(self):
        self.last_bos_index = None
        self.last_regime = "NEUTRAL"
        self.regime_hold = 0

    def _calculate_adx(self, highs, lows, closes, period=14):
        """Calculate ADX(14)"""
        if len(closes) < period + 1:
            return 0.0
        try:
            tr1 = highs - lows
            tr2 = np.abs(highs - np.roll(closes, 1))
            tr3 = np.abs(lows - np.roll(closes, 1))
            tr = np.maximum(tr1, np.maximum(tr2, tr3))
            tr = tr[1:]
            
            up = highs - np.roll(highs, 1)
            down = np.roll(lows, 1) - lows
            up = up[1:]
            down = down[1:]
            
            plus_dm = np.where((up > down) & (up > 0), up, 0)
            minus_dm = np.where((down > up) & (down > 0), down, 0)
            
            atr = np.convolve(tr, np.ones(period) / period, mode='valid')
            if len(atr) > 0:
                plus_di = 100 * np.convolve(plus_dm, np.ones(period) / period, mode='valid') / atr
                minus_di = 100 * np.convolve(minus_dm, np.ones(period) / period, mode='valid') / atr
                di_diff = np.abs(plus_di - minus_di)
                di_sum = plus_di + minus_di
                di_ratio = np.divide(di_diff, di_sum, where=(di_sum != 0), out=np.zeros_like(di_sum))
                adx_raw = 100 * np.convolve(di_ratio, np.ones(period) / period, mode='valid')
                if len(adx_raw) > 0:
                    return float(adx_raw[-1])
            return 0.0
        except Exception:
            return 0.0

    def _calculate_bb_width(self, closes, lookback=50, period=20, std_dev=2.0):
        """Calculate Bollinger Band width and percentile"""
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
        below = sum(1 for w in widths if w < current_width)
        percentile = below / len(widths) if widths else 0.5
        
        return current_width, percentile

    def detect(self, candles):
        if len(candles) < 50:
            return RegimeResult("NEUTRAL", reason="Not enough data")

        highs = np.array([c["high"] for c in candles])
        lows = np.array([c["low"] for c in candles])
        closes = np.array([c["close"] for c in candles])
        volumes = np.array([c["volume"] for c in candles])

        # Calculate indicators
        adx = self._calculate_adx(highs, lows, closes, period=14)
        bb_width, bb_width_pct = self._calculate_bb_width(closes, lookback=50, period=20, std_dev=2.0)

        sh, sl = self._swings(highs, lows, volumes)
        structure = self._structure(sh, sl)

        bos, bos_dir, bos_idx, last_bos_price = self._bos(closes, volumes, sh, sl)

        # === SIMPLIFIED REGIME LOGIC ===
        # Use EMA direction as primary signal instead of complex BOS/ADX logic
        ema20 = np.mean(closes[-20:])
        ema50 = np.mean(closes[-50:])
        ema_spread = abs(ema20 - ema50) / ema50 if ema50 > 0 else 0
        
        regime = "NEUTRAL"
        bonus = 0
        bos_direction = bos_dir

        # Simple EMA-based trend detection
        if ema20 > ema50 * 1.002:  # 0.2% above = bullish
            regime = "TREND_BULL"
            bos_direction = "BULL"
            bonus = 10
        elif ema20 < ema50 * 0.998:  # 0.2% below = bearish
            regime = "TREND_BEAR"
            bos_direction = "BEAR"
            bonus = 10
        elif ema_spread > 0.001:  # 0.1% spread = weak trend
            regime = "TREND_BULL" if ema20 > ema50 else "TREND_BEAR"
            bonus = 5

        # === REGIME STABILIZATION (prevents flipping on every candle) ===
        if regime == self.last_regime:
            self.regime_hold = 0
        else:
            self.regime_hold += 1
            if self.regime_hold >= 2:
                self.last_regime = regime
                self.regime_hold = 0
            else:
                regime = self.last_regime

        prev_sh = sh[-1].price if sh else 0.0
        prev_sl = sl[-1].price if sl else 0.0

        return RegimeResult(
            regime=regime,
            bos=bos,
            bos_direction=bos_dir,
            structure=structure,
            adx=round(adx, 2),
            score_bonus=bonus,
            reason="v2.1-patched",
            swing_highs=sh,
            swing_lows=sl,
            prev_swing_high=prev_sh,
            prev_swing_low=prev_sl,
            last_bos_price=last_bos_price,
            bb_width=round(bb_width, 8),
            bb_width_pct=round(bb_width_pct, 3),
        )

    def _swings(self, highs, lows, volumes):
        sh, sl = [], []
        for i in range(5, len(highs) - 5):
            if highs[i] == max(highs[i-5:i+5]):
                sh.append(SwingPoint(i, highs[i], "high", volumes[i]))
            if lows[i] == min(lows[i-5:i+5]):
                sl.append(SwingPoint(i, lows[i], "low", volumes[i]))
        return sh, sl

    def _structure(self, sh, sl):
        if len(sh) < 2 or len(sl) < 2:
            return "NONE"
        if sh[-1].price > sh[-2].price and sl[-1].price > sl[-2].price:
            return "BULLISH"
        if sh[-1].price < sh[-2].price and sl[-1].price < sl[-2].price:
            return "BEARISH"
        return "NONE"

    def _bos(self, closes, volumes, sh, sl):
        avg_vol = np.mean(volumes[-20:])
        for i in range(len(closes)-2, 10, -1):
            if volumes[i] < avg_vol * 1.2:
                continue

            # use older swing (avoid noise)
            valid_highs = [s for s in sh if i - s.index > 3]
            if valid_highs:
                swing = valid_highs[-1]
                if closes[i] > swing.price and closes[i+1] > swing.price:
                    if self.last_bos_index == i:
                        continue
                    self.last_bos_index = i
                    return True, "BULL", i, swing.price

            valid_lows = [s for s in sl if i - s.index > 3]
            if valid_lows:
                swing = valid_lows[-1]
                if closes[i] < swing.price and closes[i+1] < swing.price:
                    if self.last_bos_index == i:
                        continue
                    self.last_bos_index = i
                    return True, "BEAR", i, swing.price

        return False, None, None, 0.0


def get_regime(symbol, candles, timeframe="15m"):
    if not hasattr(get_regime, "cache"):
        get_regime.cache = {}
    cache_key = f"{symbol}:{timeframe}"
    if cache_key not in get_regime.cache:
        get_regime.cache[cache_key] = RegimeDetector()
    return get_regime.cache[cache_key].detect(candles)
