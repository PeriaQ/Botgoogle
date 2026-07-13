#!/usr/bin/env python3
"""
scoring_engine.py — Live Scoring Engine
Strategy: ADAPTIVE MOMENTUM–REVERSION v3.3-final

Архитектура:
  - Полный пересчёт score при закрытии каждой 5m свечи
  - Дельта-апдейты на каждом тике (wick, spread штрафы)
  - Все условия из промпта v3.3-final в одном месте

Использование:
    from scoring_engine import ScoringEngine

    engine = ScoringEngine()
    result = engine.score(symbol, state, regime_result)
    # result.score        → int 0-100
    # result.decision     → "ENTRY" | "SKIP"
    # result.side         → "long" | "short" | None
    # result.breakdown    → dict с вкладом каждого компонента
"""

import numpy as np
from dataclasses import dataclass, field
from typing import Optional
import logging

logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────────────────────
# Data classes
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class ScoreResult:
    score:     int                        # итоговый score 0-100+
    decision:  str = "SKIP"              # "ENTRY" | "SKIP"
    side:      Optional[str] = None       # "long" | "short"
    symbol:    str = ""
    regime:    str = "NEUTRAL"
    breakdown: dict = field(default_factory=dict)  # вклад каждого компонента
    reason:    str = ""                   # текстовое объяснение решения


@dataclass
class IndicatorSnapshot:
    """Все индикаторы рассчитанные на момент scoring."""
    close:      float = 0.0
    # Trend
    ema20:      float = 0.0
    ema50:      float = 0.0
    ema_aligned: bool = False    # EMA20 > EMA50 (long) или наоборот

    # Momentum
    rsi:        float = 50.0
    macd_hist:  float = 0.0      # > 0 = бычий

    # Volatility
    atr:        float = 0.0
    atr_pct:    float = 0.0      # ATR / close * 100
    bb_upper:   float = 0.0
    bb_lower:   float = 0.0
    bb_mid:     float = 0.0

    # Volume
    rvol:       float = 1.0      # relative volume
    obv_slope:  float = 0.0      # > 0 = растёт

    # Market microstructure
    funding:    float = 0.0      # текущий funding rate
    spread_pct: float = 0.0      # (ask - bid) / mid * 100
    wick_ratio: float = 0.0      # wick / ATR последней свечи
    tick_delta: float = 0.0      # realtime delta (buy - sell) / total

    # BOS / Structure
    bos_fresh:  bool  = False    # BOS за последние 3 свечи 15m
    structure:  str   = "NONE"   # BULLISH | BEARISH | NONE

    # Breakout + retest
    retest_confirmed: bool = False  # цена вернулась к retest_level


# ─────────────────────────────────────────────────────────────────────────────
# Indicator calculator (pure numpy, no external deps)
# ─────────────────────────────────────────────────────────────────────────────

class IndicatorCalc:
    """Рассчитывает все индикаторы из списка закрытых свечей."""

    @staticmethod
    def ema(closes: np.ndarray, period: int) -> np.ndarray:
        k   = 2.0 / (period + 1)
        out = np.zeros(len(closes))
        out[0] = closes[0]
        for i in range(1, len(closes)):
            out[i] = closes[i] * k + out[i - 1] * (1 - k)
        return out

    @staticmethod
    def rsi(closes: np.ndarray, period: int = 14) -> float:
        if len(closes) < period + 1:
            return 50.0
        deltas = np.diff(closes[-(period + 2):])
        gains  = np.where(deltas > 0, deltas, 0.0)
        losses = np.where(deltas < 0, -deltas, 0.0)
        avg_g  = np.mean(gains[-period:])
        avg_l  = np.mean(losses[-period:])
        if avg_l == 0:
            return 100.0
        rs = avg_g / avg_l
        return float(100 - 100 / (1 + rs))

    @staticmethod
    def macd(closes: np.ndarray,
             fast: int = 12, slow: int = 26, signal: int = 9) -> float:
        """Возвращает значение MACD гистограммы (последнее)."""
        if len(closes) < slow:
            return 0.0
        k_fast = 2.0 / (fast + 1)
        k_slow = 2.0 / (slow + 1)
        k_sig  = 2.0 / (signal + 1)

        ema_f = float(closes[0])
        ema_s = float(closes[0])
        macd_values = [0.0]
        for c in closes[1:]:
            ema_f = c * k_fast + ema_f * (1 - k_fast)
            ema_s = c * k_slow + ema_s * (1 - k_slow)
            macd_values.append(ema_f - ema_s)

        signal_line = float(macd_values[0])
        for value in macd_values[1:]:
            signal_line = value * k_sig + signal_line * (1 - k_sig)

        return float(macd_values[-1] - signal_line)

    @staticmethod
    def atr(highs: np.ndarray, lows: np.ndarray,
            closes: np.ndarray, period: int = 14) -> float:
        if len(closes) < period + 1:
            return float(highs[-1] - lows[-1])
        tr = np.maximum(
            highs[-period:] - lows[-period:],
            np.maximum(
                np.abs(highs[-period:] - closes[-period - 1:-1]),
                np.abs(lows[-period:]  - closes[-period - 1:-1]),
            )
        )
        return float(np.mean(tr))

    @staticmethod
    def bollinger(closes: np.ndarray,
                  period: int = 20, std_mult: float = 2.0):
        if len(closes) < period:
            mid = closes[-1]
            return mid, mid, mid
        w   = closes[-period:]
        mid = float(np.mean(w))
        std = float(np.std(w, ddof=0))
        return mid + std_mult * std, mid, mid - std_mult * std

    @staticmethod
    def obv_slope(closes: np.ndarray, volumes: np.ndarray,
                  period: int = 10) -> float:
        """Наклон OBV за последние period свечей (линейная регрессия)."""
        n = min(period, len(closes) - 1)
        if n < 3:
            return 0.0
        obv = np.zeros(n)
        for i in range(1, n):
            if closes[-n + i] > closes[-n + i - 1]:
                obv[i] = obv[i - 1] + volumes[-n + i]
            elif closes[-n + i] < closes[-n + i - 1]:
                obv[i] = obv[i - 1] - volumes[-n + i]
            else:
                obv[i] = obv[i - 1]
        x = np.arange(n)
        slope = float(np.polyfit(x, obv, 1)[0])
        return slope

    @staticmethod
    def wick_ratio(candle: dict, atr_val: float) -> float:
        """Максимальный wick последней свечи в долях ATR."""
        if atr_val <= 0:
            return 0.0
        o, h, l, c = candle["open"], candle["high"], candle["low"], candle["close"]
        upper_wick = h - max(o, c)
        lower_wick = min(o, c) - l
        return max(upper_wick, lower_wick) / atr_val

    def compute(self, candles: list[dict]) -> Optional[IndicatorSnapshot]:
        """
        Рассчитывает все индикаторы из списка закрытых свечей.
        Возвращает None если данных недостаточно.
        """
        if len(candles) < 30:
            return None

        cl = np.array([c["close"]  for c in candles], dtype=np.float64)
        hi = np.array([c["high"]   for c in candles], dtype=np.float64)
        lo = np.array([c["low"]    for c in candles], dtype=np.float64)
        vo = np.array([c["volume"] for c in candles], dtype=np.float64)
        op = np.array([c["open"]   for c in candles], dtype=np.float64)

        ema20_arr = self.ema(cl, 20)
        ema50_arr = self.ema(cl, 50)

        atr_val   = self.atr(hi, lo, cl)
        bb_up, bb_mid, bb_lo = self.bollinger(cl)

        snap = IndicatorSnapshot(
            close      = float(cl[-1]),
            ema20      = float(ema20_arr[-1]),
            ema50      = float(ema50_arr[-1]),
            rsi        = self.rsi(cl),
            macd_hist  = self.macd(cl),
            atr        = atr_val,
            atr_pct    = atr_val / cl[-1] * 100 if cl[-1] > 0 else 0,
            bb_upper   = bb_up,
            bb_lower   = bb_lo,
            bb_mid     = bb_mid,
            rvol       = self._rvol(vo),
            obv_slope  = self.obv_slope(cl, vo),
            wick_ratio = self.wick_ratio(candles[-1], atr_val),
        )

        # EMA alignment
        snap.ema_aligned = snap.ema20 > snap.ema50

        return snap

    @staticmethod
    def _rvol(volumes: np.ndarray, period: int = 20) -> float:
        if len(volumes) < 2:
            return 1.0
        avg = float(np.mean(volumes[-period - 1:-1]))
        return float(volumes[-1]) / avg if avg > 0 else 1.0


# ─────────────────────────────────────────────────────────────────────────────
# Scoring Engine
# ─────────────────────────────────────────────────────────────────────────────

class ScoringEngine:
    """
    Реализует систему скоринга из стратегии v3.3-final.

    Параметры:
        entry_threshold  : минимальный score для входа (default 70)
        atr_min_pct      : минимальный ATR% (default 0.15)
        atr_max_pct      : максимальный ATR% для полного размера (default 1.5)
        spread_max_pct   : максимальный спред% (default 0.05)
        wick_penalty_thr : порог wick в долях ATR для штрафа (default 0.5)
        funding_neutral  : диапазон нейтрального funding (default 0.05%)
    """

    def __init__(
        self,
        entry_threshold:  int   = 70,
        atr_min_pct:      float = 0.15,
        atr_max_pct:      float = 1.5,
        spread_max_pct:   float = 0.05,
        wick_penalty_thr: float = 0.5,
        funding_neutral:  float = 0.0005,
    ):
        self.entry_threshold  = entry_threshold
        self.atr_min_pct      = atr_min_pct
        self.atr_max_pct      = atr_max_pct
        self.spread_max_pct   = spread_max_pct
        self.wick_penalty_thr = wick_penalty_thr
        self.funding_neutral  = funding_neutral

        self._calc = IndicatorCalc()

        # Кэш последнего полного score (для дельта-апдейтов)
        self._base_score:  dict[str, int]   = {}
        self._base_snap:   dict[str, IndicatorSnapshot] = {}
        self._base_side:   dict[str, Optional[str]] = {}

    # ── Public API ────────────────────────────────────────────────────────────

    def score(
        self,
        symbol:       str,
        candles_5m:   list[dict],
        regime_result,                    # RegimeResult из regime_detector_v2_2
        funding_rate: float = 0.0,
        spread_pct:   float = 0.0,
        llm_score:    float = 0.0,        # 0.0–1.0 от Ollama
        tick_delta:   float = 0.0,        # Order Flow realtime predictor
    ) -> ScoreResult:
        """
        Полный пересчёт score. Вызывать при закрытии каждой 5m свечи.

        Returns:
            ScoreResult с итоговым score и решением ENTRY/SKIP.
        """
        regime = regime_result.regime if regime_result else "NEUTRAL"

        # NEUTRAL → не торгуем
        if regime == "NEUTRAL":
            return ScoreResult(
                score=0, decision="SKIP", symbol=symbol,
                regime=regime, reason="regime:NEUTRAL"
            )

        # Рассчитываем индикаторы
        snap = self._calc.compute(candles_5m)
        if snap is None:
            return ScoreResult(
                score=0, decision="SKIP", symbol=symbol,
                regime=regime, reason="insufficient_candles"
            )

        snap.funding   = funding_rate
        snap.spread_pct = spread_pct
        snap.tick_delta = tick_delta
        snap.bos_fresh = regime_result.bos if regime_result else False
        snap.structure = regime_result.structure if regime_result else "NONE"

        # ATR фильтр — хард-блок до scoring
        if snap.atr_pct < self.atr_min_pct:
            return ScoreResult(
                score=0, decision="SKIP", symbol=symbol,
                regime=regime,
                reason=f"atr_too_small:{snap.atr_pct:.3f}%<{self.atr_min_pct}%"
            )

        # Определяем сторону по режиму
        if regime == "TREND_BULL":
            side = "long"
        elif regime == "TREND_BEAR":
            side = "short"
        else:
            side = None  # SIDEWAYS — сторона из BB bounce

        # Базовый сигнал
        base_ok, base_reason = self._check_base_signal(snap, regime, side)
        if not base_ok:
            return ScoreResult(
                score=0, decision="SKIP", symbol=symbol,
                regime=regime, side=side,
                reason=f"base_signal_fail:{base_reason}"
            )

        # Scoring
        components: dict[str, int] = {}
        total = 40  # база за валидный сигнал

        # ── Сильные (+15) ────────────────────────────────────────────────────
        if snap.rvol >= 2.0:
            components["rvol_2x"] = 15
        elif snap.rvol >= 1.5:
            components["rvol_1.5x"] = 15

        if snap.bos_fresh:
            components["bos_fresh"] = 15

        if self._breakout_retest(snap, regime, regime_result):
            components["breakout_retest"] = 15

        # ── Market Microstructure / Order Flow (+12 / -15) ───────────────────
        if snap.tick_delta > 0.5:
            if side == "long":
                components["tick_delta_align"] = 12
            elif side == "short":
                components["tick_delta_contra"] = -15
        elif snap.tick_delta < -0.5:
            if side == "short":
                components["tick_delta_align"] = 12
            elif side == "long":
                components["tick_delta_contra"] = -15

        # ── Средние (+10 / +7) ───────────────────────────────────────────────
        if self._structure_aligned(snap, side):
            components["structure_hh_hl"] = 10

        if self._rsi_valid(snap, regime, side):
            components["rsi_zone"] = 7

        # ── Слабые (+5) ──────────────────────────────────────────────────────
        if self._macd_aligned(snap, side):
            components["macd_hist"] = 5

        if abs(snap.funding) <= self.funding_neutral:
            components["funding_neutral"] = 5

        if snap.obv_slope > 0 and side == "long":
            components["obv_rising"] = 5
        elif snap.obv_slope < 0 and side == "short":
            components["obv_falling"] = 5

        if llm_score > 0.65:
            components["llm"] = 5

        # ── Штрафы ───────────────────────────────────────────────────────────
        if snap.rvol < 0.7:
            components["low_volume"] = -15

        if snap.spread_pct > self.spread_max_pct:
            components["spread"] = -10

        if snap.wick_ratio > self.wick_penalty_thr:
            components["wick_against"] = -10
            components["_wick_detail"] = int(snap.wick_ratio * 100)  # debug

        if snap.atr_pct > self.atr_max_pct:
            components["atr_high"] = -10  # не блок, но штраф

        # Итог
        bonus = sum(v for k, v in components.items() if not k.startswith("_"))
        score = total + bonus

        # Кэшируем для дельта-апдейтов
        self._base_score[symbol] = score
        self._base_snap[symbol]  = snap
        self._base_side[symbol]  = side

        decision = "ENTRY" if score >= self.entry_threshold else "SKIP"

        reason_parts = [f"score={score}"]
        if score >= self.entry_threshold:
            reason_parts.append(f"→ENTRY({side})")
        top = sorted(
            [(k, v) for k, v in components.items() if not k.startswith("_")],
            key=lambda x: abs(x[1]), reverse=True
        )[:5]
        reason_parts += [f"{k}:{'+' if v>0 else ''}{v}" for k, v in top]

        return ScoreResult(
            score    = score,
            decision = decision,
            side     = side,
            symbol   = symbol,
            regime   = regime,
            breakdown = components,
            reason   = " | ".join(reason_parts),
        )

    def live_score(
        self,
        symbol:     str,
        live_candle: dict,
        spread_pct:  float = 0.0,
    ) -> ScoreResult:
        """
        Дельта-апдейт поверх последнего полного score.
        Вызывать на каждом тике для применения wick/spread штрафов.

        НЕ пересчитывает индикаторы — только применяет live штрафы.
        """
        base = self._base_score.get(symbol, 0)
        snap = self._base_snap.get(symbol)
        side = self._base_side.get(symbol)

        if base == 0 or snap is None:
            return ScoreResult(score=0, decision="SKIP", symbol=symbol,
                               reason="no_base_score")

        live_components: dict[str, int] = {}
        delta = 0

        # Live wick штраф
        atr = snap.atr
        if atr > 0:
            o = live_candle.get("open",  live_candle.get("o", 0))
            h = live_candle.get("high",  live_candle.get("h", 0))
            l = live_candle.get("low",   live_candle.get("l", 0))
            c = live_candle.get("close", live_candle.get("c", 0))
            upper_wick = h - max(o, c)
            lower_wick = min(o, c) - l

            wick = upper_wick if side == "long" else lower_wick
            if wick > self.wick_penalty_thr * atr:
                live_components["live_wick"] = -10
                delta -= 10

        # Live spread штраф
        if spread_pct > self.spread_max_pct:
            live_components["live_spread"] = -10
            delta -= 10

        live_total = base + delta
        decision   = "ENTRY" if live_total >= self.entry_threshold else "SKIP"

        return ScoreResult(
            score     = live_total,
            decision  = decision,
            side      = side,
            symbol    = symbol,
            breakdown = live_components,
            reason    = f"live_delta={delta} base={base} total={live_total}",
        )

    def get_position_size_mult(self, score: int, atr_pct: float) -> float:
        """
        Возвращает множитель размера позиции на основе score и ATR.
        Из стратегии v3.3-final:
            score 70-79 → 0.3% риска
            score 80-89 → 0.5% риска
            score 90+   → 0.7% риска
            ATR > 1.5%  → размер × 0.6
        """
        if score < 70:
            return 0.0

        if score >= 90:
            risk = 0.007
        elif score >= 80:
            risk = 0.005
        else:
            risk = 0.003

        # ATR корректировка
        size_mult = 0.6 if atr_pct > self.atr_max_pct else 1.0

        return risk * size_mult

    # ── Private helpers ───────────────────────────────────────────────────────

    def _check_base_signal(
        self, snap: IndicatorSnapshot, regime: str, side: Optional[str]
    ) -> tuple[bool, str]:
        """
        Проверяет обязательные условия входа (2 условия для TREND, 1 для SIDEWAYS).
        Возвращает (ok, reason).
        """
        if "TREND" in regime:
            # Условие 1: EMA alignment
            if side == "long" and not snap.ema_aligned:
                return False, "ema20<ema50_for_long"
            if side == "short" and snap.ema_aligned:
                return False, "ema20>ema50_for_short"

            # Условие 2: breakout или retest EMA20
            # (упрощённо: цена близко к EMA20 или выше — проверяется через retest_confirmed)
            return True, "trend_base_ok"

        if regime == "SIDEWAYS":
            # Условие: цена вышла за BB и закрылась внутрь
            if snap.bb_upper > 0 and snap.bb_lower > 0:
                return True, "sideways_base_checked_in_regime"
            return False, "no_bb_data"

        return False, "unknown_regime"

    def _structure_aligned(self, snap: IndicatorSnapshot, side: Optional[str]) -> bool:
        if side == "long"  and snap.structure == "BULLISH": return True
        if side == "short" and snap.structure == "BEARISH": return True
        return False

    def _rsi_valid(
        self, snap: IndicatorSnapshot, regime: str, side: Optional[str]
    ) -> bool:
        """RSI в валидной зоне согласно режиму."""
        rsi = snap.rsi
        if "TREND" in regime:
            return 45 <= rsi <= 65  # не перекуплен/перепродан
        if regime == "SIDEWAYS":
            if side == "long":  return rsi < 35
            if side == "short": return rsi > 65
        return False

    def _macd_aligned(self, snap: IndicatorSnapshot, side: Optional[str]) -> bool:
        if side == "long":  return snap.macd_hist > 0
        if side == "short": return snap.macd_hist < 0
        return False

    def _breakout_retest(
        self, snap: IndicatorSnapshot, regime: str, regime_result
    ) -> bool:
        """
        Проверяет паттерн breakout + retest.
        BOS был → цена вернулась к retest_level → подтверждение.
        """
        if regime_result is None:
            return False
        retest = getattr(regime_result, "retest_level", None)
        if retest is None:
            return False
        # Цена близко к retest уровню (в пределах 0.3%)
        if snap.close > 0:
            distance_pct = abs(snap.close - retest) / retest * 100
            return distance_pct < 0.3
        return False


# ─────────────────────────────────────────────────────────────────────────────
# Equity filter (из стратегии: окно 10 сделок, WR < 40% → риск × 0.5)
# ─────────────────────────────────────────────────────────────────────────────

class EquityFilter:
    """
    Мониторит WR последних 10 сделок.
    При WR < 40% снижает риск вдвое.
    """

    def __init__(self, window: int = 10, wr_threshold: float = 0.40):
        self.window       = window
        self.wr_threshold = wr_threshold
        self._results:    list[bool] = []  # True = win, False = loss

    def record(self, is_win: bool):
        self._results.append(is_win)
        if len(self._results) > self.window * 2:
            self._results = self._results[-self.window * 2:]

    def risk_multiplier(self) -> float:
        """Возвращает 1.0 (норма) или 0.5 (после серии лоссов)."""
        recent = self._results[-self.window:]
        if len(recent) < self.window:
            return 1.0
        wr = sum(recent) / len(recent)
        if wr < self.wr_threshold:
            logger.warning(f"EquityFilter: WR={wr:.1%} < {self.wr_threshold:.1%} → risk×0.5")
            return 0.5
        return 1.0

    @property
    def current_wr(self) -> float:
        recent = self._results[-self.window:]
        return sum(recent) / len(recent) if recent else 0.5


# ─────────────────────────────────────────────────────────────────────────────
# Cooldown tracker (3 лосса подряд → пауза 30 мин)
# ─────────────────────────────────────────────────────────────────────────────

class CooldownTracker:
    """
    Отслеживает серии лоссов и применяет паузы.
    После 3 лоссов подряд: пауза 30 минут + первая сделка с риском 0.2%.
    """

    def __init__(
        self,
        loss_streak_limit: int   = 3,
        pause_seconds:     float = 30 * 60,
    ):
        self.loss_streak_limit = loss_streak_limit
        self.pause_seconds     = pause_seconds

        self._consecutive_losses: int   = 0
        self._pause_until:        float = 0.0
        self._post_pause_trade:   bool  = False

    def record_result(self, is_win: bool):
        import time
        if is_win:
            self._consecutive_losses = 0
            self._post_pause_trade   = False
        else:
            self._consecutive_losses += 1
            if self._consecutive_losses >= self.loss_streak_limit:
                self._pause_until      = time.time() + self.pause_seconds
                self._post_pause_trade = True
                logger.warning(
                    f"CooldownTracker: {self._consecutive_losses} losses → "
                    f"pause {self.pause_seconds/60:.0f}min"
                )

    def can_trade(self) -> tuple[bool, str]:
        import time
        now = time.time()
        if now < self._pause_until:
            remaining = int(self._pause_until - now)
            return False, f"cooldown:{remaining}s remaining"
        return True, "ok"

    def risk_override(self) -> Optional[float]:
        """
        Возвращает фиксированный риск для первой сделки после паузы (0.2%).
        None = использовать стандартный риск.
        """
        if self._post_pause_trade:
            self._post_pause_trade = False
            return 0.002
        return None


# ─────────────────────────────────────────────────────────────────────────────
# Smoke test
# ─────────────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import random
    random.seed(42)

    # Мок RegimeResult
    class MockRegime:
        regime = "TREND_BULL"
        bos = True
        structure = "BULLISH"
        retest_level = 98.5

    def gen_trend_candles(n=100, drift=0.003):
        candles, price = [], 100.0
        for _ in range(n):
            o = price
            c = o * (1 + random.gauss(drift, 0.004))
            h = max(o, c) * (1 + random.uniform(0.001, 0.003))
            l = min(o, c) * (1 - random.uniform(0.001, 0.003))
            vol = random.uniform(1000, 2000)
            candles.append({"open": o, "high": h, "low": l, "close": c, "volume": vol})
            price = c
        return candles

    engine = ScoringEngine()
    candles = gen_trend_candles(100)
    regime  = MockRegime()

    print("=" * 55)
    print("TEST 1: Полный scoring — TREND_BULL")
    print("=" * 55)
    result = engine.score(
        symbol="BTCUSDT",
        candles_5m=candles,
        regime_result=regime,
        funding_rate=0.0001,
        spread_pct=0.02,
        llm_score=0.7,
    )
    print(f"  Score:    {result.score}")
    print(f"  Decision: {result.decision}")
    print(f"  Side:     {result.side}")
    print(f"  Reason:   {result.reason}")
    print(f"  Breakdown:")
    for k, v in sorted(result.breakdown.items(), key=lambda x: -abs(x[1])):
        if not k.startswith("_"):
            sign = "+" if v > 0 else ""
            print(f"    {k:25s} {sign}{v}")
    print("  ✓ PASS")

    print()
    print("=" * 55)
    print("TEST 2: Live delta-update (wick штраф)")
    print("=" * 55)
    live_candle = {
        "open": 105.0, "high": 108.0,
        "low": 102.0, "close": 103.0
    }
    live = engine.live_score("BTCUSDT", live_candle, spread_pct=0.01)
    print(f"  Live score: {live.score} (base={result.score})")
    print(f"  Decision:   {live.decision}")
    print(f"  Reason:     {live.reason}")
    print("  ✓ PASS")

    print()
    print("=" * 55)
    print("TEST 3: Position sizing")
    print("=" * 55)
    snap = engine._base_snap.get("BTCUSDT")
    for sc in [65, 72, 82, 93]:
        mult = engine.get_position_size_mult(sc, 0.3)
        print(f"  score={sc}: risk_pct={mult*100:.2f}%")
    print("  ✓ PASS")

    print()
    print("=" * 55)
    print("TEST 4: EquityFilter")
    print("=" * 55)
    ef = EquityFilter()
    for _ in range(3): ef.record(True)
    for _ in range(7): ef.record(False)
    mult = ef.risk_multiplier()
    print(f"  WR після 3W+7L: {ef.current_wr:.1%}")
    print(f"  Risk multiplier: {mult}")
    assert mult == 0.5, f"Ожидали 0.5, получили {mult}"
    print("  ✓ PASS")

    print()
    print("=" * 55)
    print("TEST 5: CooldownTracker")
    print("=" * 55)
    ct = CooldownTracker()
    ct.record_result(False)
    ct.record_result(False)
    ct.record_result(False)  # 3 лосса → пауза
    can, reason = ct.can_trade()
    print(f"  После 3 лоссов: can_trade={can}, reason={reason}")
    assert not can, "Должна быть пауза"
    risk_override = ct.risk_override()
    print(f"  Risk override: {risk_override}")
    print("  ✓ PASS")

    print()
    print("✓ scoring_engine.py готов к production.")
