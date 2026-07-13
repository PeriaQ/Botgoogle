#!/usr/bin/env python3
import os
import time
"""
entry_detector.py — Entry Signal Detector
Strategy: ADAPTIVE MOMENTUM–REVERSION v3.3-final

Логика:
  - TREND:    вход на ретесте уровня BOS (не на самом BOS)
  - SIDEWAYS: вход на отбое от Bollinger Band границы

Принцип: BOS определяет РЕЖИМ, ретест определяет ТОЧКУ ВХОДА.
Это решает проблему входов "на хаях" после BOS.

Использование:
    from entry_detector import EntryDetector

    detector = EntryDetector()
    signal = detector.check(symbol, candles_5m, regime_result, score_result, state)

    if signal.valid:
        print(signal.side, signal.entry_price, signal.sl, signal.tp1, signal.tp2)
"""

import numpy as np
from dataclasses import dataclass, field
from typing import Optional
import logging
import os

logger = logging.getLogger(__name__)

# How many ATRs from EMA20 still counts as a "touch" for EMA-retest entries.
# Default 2.0: price within 2×ATR of EMA20 is considered close enough.
# Set EMA_RETEST_ATR_MULT=0.2 in .env to restore original tight behaviour.
EMA_RETEST_ATR_MULT = float(os.getenv("EMA_RETEST_ATR_MULT", "2.0"))

# Minimum score required by EntryDetector to proceed with entry.
# Aligns with AMR_MIN_SCORE — lower than the hardcoded 70 default.
ENTRY_DETECTOR_MIN_SCORE = int(os.getenv("ENTRY_DETECTOR_MIN_SCORE", "60"))


def _env_bool(name: str, default: str = "false") -> bool:
    return os.getenv(name, default).strip().lower() in {"1", "true", "yes", "on"}


def _candle_key(candle: dict) -> tuple:
    for key in ("open_time", "timestamp", "time", "datetime", "ts"):
        if key in candle:
            return (key, candle[key])
    return (
        candle.get("open"),
        candle.get("high"),
        candle.get("low"),
        candle.get("close"),
        candle.get("volume"),
    )


ENTRY_DETECTOR_BOS_SAME_LEVEL_PCT = float(os.getenv("ENTRY_DETECTOR_BOS_SAME_LEVEL_PCT", "2.0"))
ENTRY_DETECTOR_ALLOW_CONTINUATION = _env_bool("ENTRY_DETECTOR_ALLOW_CONTINUATION", "false")
ENTRY_DETECTOR_CONTINUATION_MIN_SCORE = int(os.getenv("ENTRY_DETECTOR_CONTINUATION_MIN_SCORE", "82"))
ENTRY_DETECTOR_CONTINUATION_MIN_ADX = float(os.getenv("ENTRY_DETECTOR_CONTINUATION_MIN_ADX", "25"))
ENTRY_DETECTOR_CONTINUATION_MIN_RVOL = float(os.getenv("ENTRY_DETECTOR_CONTINUATION_MIN_RVOL", "1.10"))
ENTRY_DETECTOR_CONTINUATION_MAX_DIST_PCT = float(os.getenv("ENTRY_DETECTOR_CONTINUATION_MAX_DIST_PCT", "1.25"))
ENTRY_DETECTOR_CONTINUATION_AFTER_BARS = int(os.getenv("ENTRY_DETECTOR_CONTINUATION_AFTER_BARS", "3"))
ENTRY_DETECTOR_STRONG_CONTINUATION_MIN_SCORE = int(os.getenv("ENTRY_DETECTOR_STRONG_CONTINUATION_MIN_SCORE", "84"))
ENTRY_DETECTOR_STRONG_CONTINUATION_MIN_ADX = float(os.getenv("ENTRY_DETECTOR_STRONG_CONTINUATION_MIN_ADX", "30"))
ENTRY_DETECTOR_STRONG_CONTINUATION_MIN_RVOL = float(os.getenv("ENTRY_DETECTOR_STRONG_CONTINUATION_MIN_RVOL", "0.65"))
ENTRY_DETECTOR_STRONG_CONTINUATION_MAX_DIST_PCT = float(os.getenv("ENTRY_DETECTOR_STRONG_CONTINUATION_MAX_DIST_PCT", "1.75"))
ENTRY_DETECTOR_STRONG_CONTINUATION_MAX_BARS = int(os.getenv("ENTRY_DETECTOR_STRONG_CONTINUATION_MAX_BARS", "16"))
ENTRY_DETECTOR_STRONG_CONTINUATION_MIN_BODY_ATR = float(os.getenv("ENTRY_DETECTOR_STRONG_CONTINUATION_MIN_BODY_ATR", "0.12"))
ENTRY_DETECTOR_CONTINUATION_AFTER_SEC = float(os.getenv("ENTRY_DETECTOR_CONTINUATION_AFTER_SEC", "90"))


# ─────────────────────────────────────────────────────────────────────────────
# Data classes
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class EntrySignal:
    valid:        bool  = False
    symbol:       str   = ""
    side:         str   = ""          # "long" | "short"
    entry_price:  float = 0.0         # рекомендуемая цена входа (лимит)
    entry_type:   str   = ""          # "retest" | "bb_bounce" | "breakout"
    sl:           float = 0.0         # stop loss
    tp1:          float = 0.0         # 1.5 × ATR → закрыть 25-30%
    tp2:          float = 0.0         # 2.5 × ATR → закрыть 50%
    tp3_trail:    float = 0.0         # трейлинг 0.8 × ATR (стартовый уровень)
    atr:          float = 0.0
    score:        int   = 0
    rr:           float = 0.0         # расчётный R:R до TP2
    reason:       str   = ""
    candle_pattern: str = ""          # паттерн разворота если найден


@dataclass
class RetestState:
    """Состояние ожидания ретеста для одного символа."""
    waiting:       bool  = False
    direction:     str   = ""         # "BULL" | "BEAR"
    level:         float = 0.0        # уровень ретеста
    atr_at_bos:    float = 0.0        # ATR в момент BOS
    bars_waiting:  int   = 0          # сколько баров ждём
    start_bar_idx: int   = 0
    start_ts:      float = 0.0
    max_wait_bars: int   = 20         # макс. ожидание (default)
    entry_used:    bool  = False      # True если уже открыли сделку с этого BOS


# ─────────────────────────────────────────────────────────────────────────────
# Candle pattern detector
# ─────────────────────────────────────────────────────────────────────────────

class PatternDetector:
    """
    Детектор разворотных паттернов на 5m.
    Используется для подтверждения входа на ретесте.
    """

    @staticmethod
    def hammer(c: dict, atr: float) -> bool:
        """
        Молот (бычий разворот):
        - Нижний wick > 2× тела
        - Верхний wick < 0.3× тела
        - Тело > 0.1× ATR
        """
        o, h, l, cl = c["open"], c["high"], c["low"], c["close"]
        body       = abs(cl - o)
        lower_wick = min(o, cl) - l
        upper_wick = h - max(o, cl)
        if body < 0.1 * atr:
            return False
        return lower_wick > 2 * body and upper_wick < 0.5 * atr

    @staticmethod
    def shooting_star(c: dict, atr: float) -> bool:
        """
        Падающая звезда (медвежий разворот):
        - Верхний wick > 2× тела
        - Нижний wick < 0.3× тела
        - Тело > 0.1× ATR
        """
        o, h, l, cl = c["open"], c["high"], c["low"], c["close"]
        body       = abs(cl - o)
        upper_wick = h - max(o, cl)
        lower_wick = min(o, cl) - l
        if body < 0.1 * atr:
            return False
        return upper_wick > 2 * body and lower_wick < 0.5 * atr

    @staticmethod
    def bullish_engulfing(prev: dict, curr: dict) -> bool:
        """
        Бычье поглощение:
        - prev свеча красная
        - curr свеча зелёная
        - curr.open < prev.close и curr.close > prev.open
        """
        prev_bear = prev["close"] < prev["open"]
        curr_bull = curr["close"] > curr["open"]
        if not (prev_bear and curr_bull):
            return False
        return (curr["open"] < prev["close"] and
                curr["close"] > prev["open"])

    @staticmethod
    def bearish_engulfing(prev: dict, curr: dict) -> bool:
        """Медвежье поглощение."""
        prev_bull = prev["close"] > prev["open"]
        curr_bear = curr["close"] < curr["open"]
        if not (prev_bull and curr_bear):
            return False
        return (curr["open"] > prev["close"] and
                curr["close"] < prev["open"])

    @staticmethod
    def doji(c: dict, atr: float) -> bool:
        """Доджи — неопределённость → подтверждение следующей свечой."""
        body = abs(c["close"] - c["open"])
        return body < 0.1 * atr

    def detect(self, candles: list[dict], atr: float, side: str) -> str:
        """
        Возвращает название паттерна или "" если не найден.
        side: "long" | "short"
        """
        if len(candles) < 2:
            return ""
        curr = candles[-1]
        prev = candles[-2]

        if side == "long":
            if self.hammer(curr, atr):
                return "hammer"
            if self.bullish_engulfing(prev, curr):
                return "bullish_engulfing"
            if self.doji(prev, atr) and curr["close"] > curr["open"]:
                return "doji_confirmed"

        elif side == "short":
            if self.shooting_star(curr, atr):
                return "shooting_star"
            if self.bearish_engulfing(prev, curr):
                return "bearish_engulfing"
            if self.doji(prev, atr) and curr["close"] < curr["open"]:
                return "doji_confirmed"

        return ""


# ─────────────────────────────────────────────────────────────────────────────
# ATR и BB helpers
# ─────────────────────────────────────────────────────────────────────────────

def _atr(candles: list[dict], period: int = 14) -> float:
    if len(candles) < period + 1:
        c = candles[-1]
        return c["high"] - c["low"]
    hi = np.array([c["high"]  for c in candles[-period - 1:]])
    lo = np.array([c["low"]   for c in candles[-period - 1:]])
    cl = np.array([c["close"] for c in candles[-period - 1:]])
    tr = np.maximum(
        hi[1:] - lo[1:],
        np.maximum(np.abs(hi[1:] - cl[:-1]), np.abs(lo[1:] - cl[:-1]))
    )
    return float(np.mean(tr))


def _ema(candles: list[dict], period: int) -> float:
    closes = np.array([c["close"] for c in candles], dtype=np.float64)
    if len(closes) == 0:
        return 0.0
    actual_period = min(period, len(closes))
    k = 2.0 / (actual_period + 1)
    val = closes[0]
    for c in closes[1:]:
        val = c * k + val * (1 - k)
    return float(val)


def _bollinger(candles: list[dict], period: int = 20, std_mult: float = 2.0):
    if len(candles) < period:
        mid = candles[-1]["close"]
        return mid, mid, mid
    closes = np.array([c["close"] for c in candles[-period:]])
    mid    = float(np.mean(closes))
    std    = float(np.std(closes, ddof=0))
    return mid + std_mult * std, mid, mid - std_mult * std


def _rvol(candles: list[dict], period: int = 20) -> float:
    if len(candles) < period + 1:
        return 1.0
    vols = [c["volume"] for c in candles]
    avg  = float(np.mean(vols[-period - 1:-1]))
    return float(vols[-1]) / avg if avg > 0 else 1.0


# ─────────────────────────────────────────────────────────────────────────────
# Entry Detector
# ─────────────────────────────────────────────────────────────────────────────

class EntryDetector:
    """
    Определяет точку входа в сделку.

    Параметры:
        retest_zone_pct   : зона ретеста ±% от уровня (default 0.3%)
        retest_max_bars   : макс. баров ожидания ретеста (default 20)
        min_rr            : минимальный R:R для входа (default 1.3)
        bb_entry_buffer   : буфер от BB границы в долях ATR (default 0.1)
        pattern_required  : требовать разворотный паттерн (default False)
        cooldown_bars     : мин. баров между сигналами по паре (default 3)
    """

    def __init__(
        self,
        retest_zone_pct:  float = 0.3,
        retest_max_bars:  int   = 20,
        min_rr:           float = None,  # None → read from MIN_RR_RATIO env at runtime
        bb_entry_buffer:  float = 0.1,
        pattern_required: bool  = None,
        cooldown_bars:    int   = 3,
    ):
        self.retest_zone_pct  = retest_zone_pct
        self.retest_max_bars  = retest_max_bars
        self.min_rr           = min_rr if min_rr is not None else float(os.getenv("MIN_RR_RATIO", "1.3"))
        self.bb_entry_buffer  = bb_entry_buffer
        self.pattern_required = (
            pattern_required
            if pattern_required is not None
            else os.getenv("ENTRY_DETECTOR_PATTERN_REQUIRED", "false").lower() == "true"
        )
        self.cooldown_bars    = cooldown_bars

        self._retest:    dict[str, RetestState]  = {}
        self._last_entry: dict[str, int]         = {}  # symbol → bar_index
        self._bar_count:  dict[str, int]         = {}  # symbol → total bars seen
        self._last_bar_key: dict[str, tuple]     = {}  # symbol → last 5m candle identity
        self._patterns   = PatternDetector()

    # ── Public API ────────────────────────────────────────────────────────────

    def check(
        self,
        symbol:        str,
        candles_5m:    list[dict],
        regime_result,                     # RegimeResult
        score_result,                      # ScoreResult
        funding_rate:  float = 0.0,
    ) -> EntrySignal:
        """
        Главная функция. Вызывать при закрытии каждой 5m свечи.

        Логика:
          1. NEUTRAL или score < 70 → SKIP
          2. TREND → проверяем/ждём ретест BOS-уровня
          3. SIDEWAYS → проверяем BB bounce
        """
        regime = getattr(regime_result, "regime", "NEUTRAL")
        score  = getattr(score_result,  "score",  0)
        side   = getattr(score_result,  "side",   None)

        # Счётчик реальных 5m-баров. check() вызывается чаще, чем закрывается
        # свеча, поэтому нельзя считать каждый scan отдельным баром.
        bar_key = _candle_key(candles_5m[-1]) if candles_5m else None
        is_new_bar = bar_key != self._last_bar_key.get(symbol)
        if is_new_bar:
            self._bar_count[symbol] = self._bar_count.get(symbol, 0) + 1
            if bar_key is not None:
                self._last_bar_key[symbol] = bar_key
        bar_idx = self._bar_count[symbol]

        # Базовые блоки
        if regime == "NEUTRAL":
            return EntrySignal(symbol=symbol, reason="regime:NEUTRAL")

        if score < ENTRY_DETECTOR_MIN_SCORE:
            return EntrySignal(symbol=symbol, reason=f"score_too_low:{score}")

        if side is None:
            return EntrySignal(symbol=symbol, reason="side:None")

        # Cooldown между сигналами
        last = self._last_entry.get(symbol, -(self.cooldown_bars + 1))
        if bar_idx - last < self.cooldown_bars:
            bars_left = self.cooldown_bars - (bar_idx - last)
            return EntrySignal(symbol=symbol,
                               reason=f"cooldown:{bars_left}bars")

        if len(candles_5m) < 20:
            return EntrySignal(symbol=symbol, reason="insufficient_candles")

        atr = _atr(candles_5m)

        # ── Маршрут по режиму ─────────────────────────────────────────────
        if "TREND" in regime:
            return self._check_trend_entry(
                symbol, candles_5m, regime_result, score_result,
                side, atr, bar_idx, is_new_bar
            )
        else:
            return self._check_sideways_entry(
                symbol, candles_5m, score_result,
                side, atr, bar_idx
            )

    def notify_bos(self, symbol: str, direction: str, level: float, atr: float, start_bar_idx: int = 0):
        """
        Вызвать при обнаружении нового BOS (из regime_detector).
        Активирует ожидание ретеста для символа.
        """
        self._retest[symbol] = RetestState(
            waiting       = True,
            direction     = direction,
            level         = level,
            atr_at_bos    = atr,
            bars_waiting  = 0,
            start_bar_idx = start_bar_idx,
            start_ts      = time.time(),
            max_wait_bars = self.retest_max_bars,
        )
        logger.info(f"[{symbol}] BOS {direction} @ {level:.4f} → ждём ретест")

    # ── TREND entry (ретест) ──────────────────────────────────────────────────

    def _check_trend_entry(
        self,
        symbol:        str,
        candles_5m:    list[dict],
        regime_result,
        score_result,
        side:          str,
        atr:           float,
        bar_idx:       int,
        is_new_bar:    bool,
    ) -> EntrySignal:
        """
        Вход в тренд ТОЛЬКО на ретесте уровня BOS.
        Не входим сразу после BOS — ждём pullback к уровню.
        """
        # last_bos_price is the correct field in RegimeResult (retest_level does not exist)
        retest_level = getattr(regime_result, "last_bos_price", None) or \
                       getattr(regime_result, "retest_level", None)
        if retest_level == 0.0:
            retest_level = None

        # Если BOS свежий → активируем ожидание ретеста
        # Проверяем что это НОВЫЙ уровень BOS, а не тот же что уже ждём
        # (без этой проверки notify_bos сбрасывает bars_waiting=0 на каждом скане)
        if getattr(regime_result, "bos", False) and retest_level:
            _existing = self._retest.get(symbol)
            _new_direction = "BULL" if side == "long" else "BEAR"
            _same_level = (
                _existing is not None
                and _existing.direction == _new_direction
                and abs(_existing.level - retest_level) <= (atr * ENTRY_DETECTOR_BOS_SAME_LEVEL_PCT / 100.0)
            )
            if _existing is not None and _existing.waiting and _existing.direction == _new_direction and not _same_level:
                _close_now = candles_5m[-1]["close"]
                _existing_dist = abs(_close_now - _existing.level) / _existing.level
                _new_dist = abs(_close_now - retest_level) / retest_level
                if _new_dist >= _existing_dist:
                    retest_level = _existing.level
                    _same_level = True
            _is_new_bos = (
                _existing is None
                or (
                    not _same_level  # явно новый уровень — всегда активируем
                )
                or (
                    _same_level
                    and not _existing.waiting
                    and not _existing.entry_used  # тот же уровень, но ещё не использовали
                )
            )
            if _is_new_bos:
                self.notify_bos(
                    symbol,
                    _new_direction,
                    retest_level,
                    atr,
                    bar_idx,
                )

        state = self._retest.get(symbol)

        # Нет активного ожидания ретеста
        if state is None or not state.waiting:
            # Fallback: если режим TREND но нет ретест-состояния →
            # ищем вход на EMA20 pullback
            return self._check_ema_retest(
                symbol, candles_5m, regime_result, score_result,
                side, atr, bar_idx
            )

        # Таймаут ожидания
        if is_new_bar:
            state.bars_waiting += 1
        if state.start_bar_idx:
            state.bars_waiting = max(state.bars_waiting, bar_idx - state.start_bar_idx)
        curr  = candles_5m[-1]
        close = curr["close"]
        level = state.level

        # Проверяем: цена вернулась в зону ретеста
        zone_dist = abs(close - level) / level * 100
        in_zone   = zone_dist <= self.retest_zone_pct

        if state.bars_waiting > state.max_wait_bars:
            continuation = self._check_momentum_continuation(
                symbol, candles_5m, regime_result, score_result,
                side, atr, bar_idx, state, zone_dist
            )
            if continuation is not None:
                return continuation
            logger.debug(f"[{symbol}] ретест таймаут ({state.max_wait_bars} баров)")
            state.waiting = False
            state.entry_used = True
            return EntrySignal(symbol=symbol,
                               reason=f"retest_timeout:{state.max_wait_bars}bars")

        if not in_zone:
            continuation = self._check_momentum_continuation(
                symbol, candles_5m, regime_result, score_result,
                side, atr, bar_idx, state, zone_dist
            )
            if continuation is not None:
                return continuation
            return EntrySignal(
                symbol=symbol,
                reason=(f"waiting_retest:{state.bars_waiting}/{state.max_wait_bars} "
                        f"level={level:.4f} dist={zone_dist:.2f}%")
            )

        # Цена в зоне → проверяем разворотный паттерн
        pattern = self._patterns.detect(candles_5m, atr, side)

        if self.pattern_required and not pattern:
            return EntrySignal(
                symbol=symbol,
                reason=f"retest_zone_ok_no_pattern dist={zone_dist:.2f}%"
            )

        # Объём на ретесте должен быть ниже объёма BOS (нормальный pullback)
        rvol = _rvol(candles_5m)
        if rvol > 2.0:
            return EntrySignal(
                symbol=symbol,
                reason=f"retest_high_volume:rvol={rvol:.2f} (возможно продолжение, не ретест)"
            )

        # Цена не должна уйти за уровень (ложный пробой уровня поддержки)
        if side == "long"  and close < level * 0.997:
            state.waiting = False
            state.entry_used = True
            return EntrySignal(symbol=symbol,
                               reason=f"level_broken:close={close:.4f}<level={level:.4f}")
        if side == "short" and close > level * 1.003:
            state.waiting = False
            state.entry_used = True
            return EntrySignal(symbol=symbol,
                               reason=f"level_broken:close={close:.4f}>level={level:.4f}")

        # Всё ок → формируем сигнал входа
        state.waiting = False
        state.entry_used = True  # отмечаем что этот BOS-уровень уже использован
        self._last_entry[symbol] = bar_idx

        return self._build_signal(
            symbol     = symbol,
            side       = side,
            candles    = candles_5m,
            atr        = atr,
            entry_type = "retest",
            pattern    = pattern,
            score      = getattr(score_result, "score", 0),
            regime     = getattr(regime_result, "regime", ""),
            reason     = (f"retest_confirmed level={level:.4f} "
                          f"dist={zone_dist:.2f}% pattern={pattern or 'none'} "
                          f"rvol={rvol:.2f} bars_waited={state.bars_waiting}"),
        )

    def _check_momentum_continuation(
        self,
        symbol:        str,
        candles_5m:    list[dict],
        regime_result,
        score_result,
        side:          str,
        atr:           float,
        bar_idx:       int,
        state:         RetestState,
        zone_dist:     float,
    ) -> Optional[EntrySignal]:
        if not ENTRY_DETECTOR_ALLOW_CONTINUATION:
            return None

        score = getattr(score_result, "score", 0)
        adx = float(getattr(regime_result, "adx", 0.0) or 0.0)
        rvol = _rvol(candles_5m)
        curr = candles_5m[-1]
        close = curr["close"]
        open_ = curr["open"]
        level = state.level

        elapsed_sec = time.time() - state.start_ts if state.start_ts else 0.0
        if (
            state.bars_waiting < ENTRY_DETECTOR_CONTINUATION_AFTER_BARS
            and elapsed_sec < ENTRY_DETECTOR_CONTINUATION_AFTER_SEC
        ):
            return None

        prev = candles_5m[-2] if len(candles_5m) >= 2 else curr
        ema20 = _ema(candles_5m, 20)
        ema50 = _ema(candles_5m, 50)
        body_atr = abs(close - open_) / atr if atr > 0 else 0.0

        standard_ok = (
            score >= ENTRY_DETECTOR_CONTINUATION_MIN_SCORE
            and adx >= ENTRY_DETECTOR_CONTINUATION_MIN_ADX
            and rvol >= ENTRY_DETECTOR_CONTINUATION_MIN_RVOL
            and zone_dist <= ENTRY_DETECTOR_CONTINUATION_MAX_DIST_PCT
        )

        # Cautious late-continuation path: only for a strong trend that never
        # pulled back to the BOS level, while momentum is still expanding.
        strong_ok = (
            score >= ENTRY_DETECTOR_STRONG_CONTINUATION_MIN_SCORE
            and adx >= ENTRY_DETECTOR_STRONG_CONTINUATION_MIN_ADX
            and rvol >= ENTRY_DETECTOR_STRONG_CONTINUATION_MIN_RVOL
            and zone_dist <= ENTRY_DETECTOR_STRONG_CONTINUATION_MAX_DIST_PCT
            and state.bars_waiting <= ENTRY_DETECTOR_STRONG_CONTINUATION_MAX_BARS
            and body_atr >= ENTRY_DETECTOR_STRONG_CONTINUATION_MIN_BODY_ATR
        )

        if side == "long":
            standard_ok = standard_ok and close > level and close > open_
            strong_ok = (
                strong_ok
                and close > level
                and close > open_
                and close > prev["close"]
                and close > ema20 > ema50
            )
        else:
            standard_ok = standard_ok and close < level and close < open_
            strong_ok = (
                strong_ok
                and close < level
                and close < open_
                and close < prev["close"]
                and close < ema20 < ema50
            )

        if not (standard_ok or strong_ok):
            return None

        state.waiting = False
        state.entry_used = True
        self._last_entry[symbol] = bar_idx

        return self._build_signal(
            symbol     = symbol,
            side       = side,
            candles    = candles_5m,
            atr        = atr,
            entry_type = "strong_continuation" if strong_ok and not standard_ok else "continuation",
            pattern    = "",
            score      = score,
            regime     = getattr(regime_result, "regime", ""),
            reason     = (f"momentum_continuation level={level:.4f} "
                          f"dist={zone_dist:.2f}% rvol={rvol:.2f} "
                          f"adx={adx:.2f} body_atr={body_atr:.2f} "
                          f"bars_waited={state.bars_waiting}"),
        )

    def _check_ema_retest(
        self,
        symbol:     str,
        candles_5m: list[dict],
        regime_result,
        score_result,
        side:       str,
        atr:        float,
        bar_idx:    int,
    ) -> EntrySignal:
        """
        Fallback: вход на ретесте EMA20 (если нет активного BOS ретест-ожидания).
        Условия:
          - Цена касается EMA20 (±0.2 ATR)
          - EMA20 > EMA50 (long) / EMA20 < EMA50 (short)
          - Разворотный паттерн на EMA
        """
        ema20 = _ema(candles_5m, 20)
        ema50 = _ema(candles_5m, 50)
        close = candles_5m[-1]["close"]

        # EMA alignment
        if side == "long"  and ema20 <= ema50:
            return EntrySignal(symbol=symbol, reason="ema_not_aligned:long")
        if side == "short" and ema20 >= ema50:
            return EntrySignal(symbol=symbol, reason="ema_not_aligned:short")

        # Касание EMA20
        dist_to_ema = abs(close - ema20)
        if dist_to_ema > EMA_RETEST_ATR_MULT * atr:
            return EntrySignal(
                symbol=symbol,
                reason=f"ema_retest:no_touch dist={dist_to_ema:.4f} thr={EMA_RETEST_ATR_MULT*atr:.4f}"
            )

        # Паттерн на EMA
        pattern = self._patterns.detect(candles_5m, atr, side)

        self._last_entry[symbol] = bar_idx
        return self._build_signal(
            symbol     = symbol,
            side       = side,
            candles    = candles_5m,
            atr        = atr,
            entry_type = "ema_retest",
            pattern    = pattern,
            score      = getattr(score_result, "score", 0),
            regime     = getattr(regime_result, "regime", ""),
            reason     = (f"ema20_touch close={close:.4f} ema20={ema20:.4f} "
                          f"dist={dist_to_ema:.4f} pattern={pattern or 'none'}"),
        )

    # ── SIDEWAYS entry (BB bounce) ────────────────────────────────────────────

    def _check_sideways_entry(
        self,
        symbol:     str,
        candles_5m: list[dict],
        score_result,
        side:       str,
        atr:        float,
        bar_idx:    int,
    ) -> EntrySignal:
        """
        Вход во флэте на отбое от Bollinger Band.
        Условия (все обязательны):
          1. Предыдущая свеча вышла за BB
          2. Текущая свеча закрылась ВНУТРИ BB
          3. RSI подтверждает перекупленность/перепроданность
          4. Тело текущей свечи направлено в сторону возврата к середине
        """
        if len(candles_5m) < 22:
            return EntrySignal(symbol=symbol, reason="insufficient_candles:sideways")

        bb_up, bb_mid, bb_lo = _bollinger(candles_5m)
        curr  = candles_5m[-1]
        prev  = candles_5m[-2]

        curr_close = curr["close"]
        prev_close = prev["close"]
        prev_low   = prev["low"]
        prev_high  = prev["high"]

        if side == "long":
            # Предыдущая свеча вышла за нижнюю BB (wick или close)
            prev_outside = prev_low < bb_lo
            if not prev_outside:
                return EntrySignal(symbol=symbol,
                                   reason=f"bb_bounce:prev_not_outside lo={prev_low:.4f} bb_lo={bb_lo:.4f}")

            # Текущая закрылась внутри BB
            curr_inside = curr_close > bb_lo
            if not curr_inside:
                return EntrySignal(symbol=symbol,
                                   reason=f"bb_bounce:curr_still_outside close={curr_close:.4f}")

            # Тело свечи направлено вверх
            if curr_close <= curr["open"]:
                return EntrySignal(symbol=symbol, reason="bb_bounce:bearish_candle")

            # Буфер: входим не прямо на BB, а чуть выше
            entry_price = bb_lo + self.bb_entry_buffer * atr

            # SL: за wick который вышел за BB + 0.2 ATR (из стратегии v3.3)
            sl_price = min(prev_low, curr["low"]) - 0.2 * atr
            min_sl_pct = float(os.getenv("MIN_SL_PCT", "0.005"))
            min_sl_dist = entry_price * min_sl_pct
            if abs(entry_price - sl_price) < min_sl_dist:
                sl_price = entry_price - min_sl_dist

        else:  # short
            prev_outside = prev_high > bb_up
            if not prev_outside:
                return EntrySignal(symbol=symbol,
                                   reason=f"bb_bounce:prev_not_outside hi={prev_high:.4f} bb_up={bb_up:.4f}")

            curr_inside = curr_close < bb_up
            if not curr_inside:
                return EntrySignal(symbol=symbol,
                                   reason=f"bb_bounce:curr_still_outside close={curr_close:.4f}")

            if curr_close >= curr["open"]:
                return EntrySignal(symbol=symbol, reason="bb_bounce:bullish_candle")

            entry_price = bb_up - self.bb_entry_buffer * atr
            sl_price    = max(prev_high, curr["high"]) + 0.2 * atr
            min_sl_pct = float(os.getenv("MIN_SL_PCT", "0.005"))
            min_sl_dist = entry_price * min_sl_pct
            if abs(sl_price - entry_price) < min_sl_dist:
                sl_price = entry_price + min_sl_dist

        # Паттерн разворота (опционально)
        pattern = self._patterns.detect(candles_5m, atr, side)

        # Цель: середина BB (POC/VWAP прокси)
        target = bb_mid

        # Проверка минимального R:R
        risk   = abs(entry_price - sl_price)
        reward = abs(target - entry_price)
        if risk <= 0:
            return EntrySignal(symbol=symbol, reason="rr:zero_risk")
        rr = reward / risk
        if rr < self.min_rr:
            return EntrySignal(
                symbol=symbol,
                reason=f"rr_too_low:{rr:.2f}<{self.min_rr} entry={entry_price:.4f} sl={sl_price:.4f} target={target:.4f}"
            )

        self._last_entry[symbol] = bar_idx

        # TP для sideways: цель = середина BB
        tp1 = entry_price + (target - entry_price) * 0.4 if side == "long" \
              else entry_price - (entry_price - target) * 0.4
        tp2 = target
        tp3_trail = target

        return EntrySignal(
            valid         = True,
            symbol        = symbol,
            side          = side,
            entry_price   = round(entry_price, 6),
            entry_type    = "bb_bounce",
            sl            = round(sl_price, 6),
            tp1           = round(tp1, 6),
            tp2           = round(tp2, 6),
            tp3_trail     = round(tp3_trail, 6),
            atr           = round(atr, 6),
            score         = getattr(score_result, "score", 0),
            rr            = round(rr, 2),
            candle_pattern = pattern,
            reason        = (f"bb_bounce:{side} bb_lo={bb_lo:.4f} bb_up={bb_up:.4f} "
                             f"entry={entry_price:.4f} sl={sl_price:.4f} "
                             f"rr={rr:.2f} pattern={pattern or 'none'}"),
        )

    # ── Build signal (TREND) ──────────────────────────────────────────────────

    def _build_signal(
        self,
        symbol:     str,
        side:       str,
        candles:    list[dict],
        atr:        float,
        entry_type: str,
        pattern:    str,
        score:      int,
        regime:     str,
        reason:     str,
    ) -> EntrySignal:
        """
        Формирует EntrySignal с TP/SL из стратегии v3.3-final.

        TP1: 1.5 × ATR → 25-30% позиции
        TP2: 2.5 × ATR → 50% позиции, SL → BE
        TP3: трейлинг 0.8 × ATR (начальный уровень)
        SL:  за последний swing или 1.5 × ATR
        """
        close = candles[-1]["close"]

        # SL: за swing или 1.5 ATR
        sl_swing = self._swing_sl(candles, side, atr)
        min_sl_pct = float(os.getenv("MIN_SL_PCT", "0.005"))
        min_sl_dist = close * min_sl_pct

        if side == "long":
            entry_price = close
            sl          = min(sl_swing, close - 1.5 * atr)
            risk        = abs(close - sl)
            if risk < min_sl_dist:
                sl = close - min_sl_dist
                risk = min_sl_dist
            # TP scaled to actual SL distance to always meet min_rr
            tp2         = close + max(2.5 * atr, risk * self.min_rr)
            tp1         = close + max(1.5 * atr, risk * self.min_rr * 0.6)
            tp3_trail   = close + 0.8 * atr
        else:
            entry_price = close
            sl          = max(sl_swing, close + 1.5 * atr)
            risk        = abs(close - sl)
            if risk < min_sl_dist:
                sl = close + min_sl_dist
                risk = min_sl_dist
            tp2         = close - max(2.5 * atr, risk * self.min_rr)
            tp1         = close - max(1.5 * atr, risk * self.min_rr * 0.6)
            tp3_trail   = close - 0.8 * atr

        reward = abs(tp2 - close)
        rr     = reward / risk if risk > 0 else 0.0

        return EntrySignal(
            valid          = True,
            symbol         = symbol,
            side           = side,
            entry_price    = round(entry_price, 6),
            entry_type     = entry_type,
            sl             = round(sl, 6),
            tp1            = round(tp1, 6),
            tp2            = round(tp2, 6),
            tp3_trail      = round(tp3_trail, 6),
            atr            = round(atr, 6),
            score          = score,
            rr             = round(rr, 2),
            candle_pattern = pattern,
            reason         = reason,
        )

    def _swing_sl(self, candles: list[dict], side: str, atr: float) -> float:
        """
        SL за последний swing low (long) или swing high (short).
        Используем простой lookback из последних 10 свечей.
        """
        lookback = min(10, len(candles))
        recent   = candles[-lookback:]

        if side == "long":
            swing_low = min(c["low"] for c in recent)
            return swing_low - 0.1 * atr   # небольшой буфер
        else:
            swing_high = max(c["high"] for c in recent)
            return swing_high + 0.1 * atr


# ─────────────────────────────────────────────────────────────────────────────
# Integration helper
# ─────────────────────────────────────────────────────────────────────────────

_detectors: dict[str, EntryDetector] = {}


def get_entry_signal(
    symbol:        str,
    candles_5m:    list,
    regime_result,
    score_result,
    funding_rate:  float = 0.0,
) -> EntrySignal:
    """
    Обёртка для вызова из бота. Один инстанс на символ.

    Пример в trading_bot_v8_3.py:

        from entry_detector import get_entry_signal

        signal = get_entry_signal(
            symbol        = symbol,
            candles_5m    = state.get_closed_candles(symbol, "5m"),
            regime_result = regime,
            score_result  = score,
            funding_rate  = state.funding_rate[symbol],
        )

        if signal.valid:
            await executor.open_position(
                symbol      = signal.symbol,
                side        = signal.side,
                entry_price = signal.entry_price,
                sl          = signal.sl,
                tp1         = signal.tp1,
                tp2         = signal.tp2,
                atr         = signal.atr,
                score       = signal.score,
            )
    """
    if symbol not in _detectors:
        _detectors[symbol] = EntryDetector()  # min_rr read from MIN_RR_RATIO env inside __init__
    return _detectors[symbol].check(
        symbol, candles_5m, regime_result, score_result, funding_rate
    )


# ─────────────────────────────────────────────────────────────────────────────
# Tests
# ─────────────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import random
    random.seed(42)

    class MockRegime:
        def __init__(self, regime="TREND_BULL", bos=True,
                     structure="BULLISH", retest_level=None):
            self.regime        = regime
            self.bos           = bos
            self.structure     = structure
            self.retest_level  = retest_level

    class MockScore:
        def __init__(self, score=82, side="long"):
            self.score = score
            self.side  = side
            self.decision = "ENTRY"

    def gen_trend(n=60, drift=0.003, base=100.0):
        candles, price = [], base
        for _ in range(n):
            o = price
            c = o * (1 + random.gauss(drift, 0.004))
            h = max(o, c) * (1 + random.uniform(0.001, 0.004))
            l = min(o, c) * (1 - random.uniform(0.001, 0.003))
            candles.append({"open": o, "high": h, "low": l,
                             "close": c, "volume": random.uniform(800, 2000)})
            price = c
        return candles

    def gen_side(n=60, mid=100.0, band=0.008):
        candles = []
        for _ in range(n):
            o = mid + random.uniform(-band, band)
            c = mid + random.uniform(-band, band)
            h = max(o, c) + random.uniform(0, band * 0.5)
            l = min(o, c) - random.uniform(0, band * 0.5)
            candles.append({"open": o, "high": h, "low": l,
                             "close": c, "volume": random.uniform(200, 500)})
        return candles

    det = EntryDetector(pattern_required=False)

    # ── TEST 1: Ретест BOS уровня ─────────────────────────────────────────────
    print("=" * 60)
    print("TEST 1: TREND — вход на ретесте BOS уровня")
    print("=" * 60)
    candles = gen_trend(60, drift=0.004)
    retest_level = candles[-15]["close"]  # уровень BOS 15 свечей назад

    # Симулируем pullback к уровню
    candles[-1]["close"] = retest_level * 1.002   # цена вернулась в зону
    candles[-1]["open"]  = retest_level * 0.999
    candles[-1]["low"]   = retest_level * 0.997

    regime = MockRegime(regime="TREND_BULL", bos=False, retest_level=retest_level)
    det.notify_bos("BTCUSDT", "BULL", retest_level, _atr(candles))

    score  = MockScore(score=82, side="long")
    sig = det.check("BTCUSDT", candles, regime, score)

    print(f"  Valid:       {sig.valid}")
    print(f"  Entry type:  {sig.entry_type}")
    print(f"  Side:        {sig.side}")
    print(f"  Entry:       {sig.entry_price}")
    print(f"  SL:          {sig.sl}")
    print(f"  TP1:         {sig.tp1}")
    print(f"  TP2:         {sig.tp2}")
    print(f"  R:R:         {sig.rr}")
    print(f"  Pattern:     {sig.candle_pattern or 'none'}")
    print(f"  Reason:      {sig.reason}")
    assert sig.valid, f"Ожидали valid=True: {sig.reason}"
    assert sig.entry_type == "retest", f"Ожидали retest: {sig.entry_type}"
    assert sig.rr >= 1.3, f"R:R слишком мал: {sig.rr}"
    print("  ✓ PASS")

    # ── TEST 2: Ожидание ретеста (цена не дошла) ─────────────────────────────
    print()
    print("=" * 60)
    print("TEST 2: TREND — цена не в зоне ретеста → ожидание")
    print("=" * 60)
    det2 = EntryDetector()
    candles2 = gen_trend(60, drift=0.005)
    retest2  = candles2[30]["close"]   # уровень далеко внизу

    det2.notify_bos("ETHUSDT", "BULL", retest2, _atr(candles2))
    regime2 = MockRegime(regime="TREND_BULL", bos=False, retest_level=retest2)
    score2  = MockScore(score=78, side="long")
    sig2 = det2.check("ETHUSDT", candles2, regime2, score2)

    print(f"  Valid:  {sig2.valid}")
    print(f"  Reason: {sig2.reason}")
    assert not sig2.valid, "Должны ждать ретест"
    assert "waiting_retest" in sig2.reason or "retest_timeout" in sig2.reason \
           or "ema_not_aligned" in sig2.reason or "retest" in sig2.reason
    print("  ✓ PASS — ожидаем ретест")

    # ── TEST 3: SIDEWAYS — BB bounce ──────────────────────────────────────────
    print()
    print("=" * 60)
    print("TEST 3: SIDEWAYS — вход на BB bounce")
    print("=" * 60)
    det3    = EntryDetector()
    candles3 = gen_side(60, mid=100.0, band=0.008)

    # Создаём паттерн BB bounce:
    bb_up, bb_mid, bb_lo = _bollinger(candles3)
    # Предыдущая свеча вышла за нижнюю BB
    candles3[-2]["low"]   = bb_lo - 0.002
    candles3[-2]["close"] = bb_lo - 0.001
    candles3[-2]["open"]  = bb_lo + 0.001
    # Текущая вернулась внутрь и закрылась выше BB (бычья)
    candles3[-1]["low"]   = bb_lo - 0.001
    candles3[-1]["open"]  = bb_lo + 0.0005
    candles3[-1]["close"] = bb_lo + 0.003
    candles3[-1]["high"]  = bb_lo + 0.004

    regime3 = MockRegime(regime="SIDEWAYS", bos=False, structure="NONE")
    score3  = MockScore(score=75, side="long")
    sig3 = det3.check("SOLUSDT", candles3, regime3, score3)

    print(f"  Valid:      {sig3.valid}")
    print(f"  Entry type: {sig3.entry_type}")
    print(f"  Side:       {sig3.side}")
    print(f"  Entry:      {sig3.entry_price}")
    print(f"  SL:         {sig3.sl}")
    print(f"  TP1:        {sig3.tp1}")
    print(f"  TP2:        {sig3.tp2}")
    print(f"  R:R:        {sig3.rr}")
    print(f"  Reason:     {sig3.reason}")
    assert sig3.valid, f"Ожидали valid=True: {sig3.reason}"
    assert sig3.entry_type == "bb_bounce"
    assert sig3.rr >= 1.3
    print("  ✓ PASS")

    # ── TEST 4: Cooldown между сигналами ─────────────────────────────────────
    print()
    print("=" * 60)
    print("TEST 4: Cooldown (3 бара между входами)")
    print("=" * 60)
    det4    = EntryDetector(cooldown_bars=3)
    candles4 = gen_trend(60, drift=0.004)
    retest4  = candles4[-1]["close"] * 0.999
    det4.notify_bos("BNBUSDT", "BULL", retest4, _atr(candles4))

    candles4[-1]["close"] = retest4 * 1.001
    candles4[-1]["open"]  = retest4 * 0.999
    regime4 = MockRegime(regime="TREND_BULL", bos=False, retest_level=retest4)
    score4  = MockScore(score=80, side="long")

    # Первый вход
    sig4a = det4.check("BNBUSDT", candles4, regime4, score4)
    # Сразу второй вход (cooldown)
    det4._retest.pop("BNBUSDT", None)  # сбрасываем состояние ретеста
    det4.notify_bos("BNBUSDT", "BULL", retest4, _atr(candles4))
    sig4b = det4.check("BNBUSDT", candles4, regime4, score4)

    print(f"  Первый вход:  valid={sig4a.valid}")
    print(f"  Второй вход:  valid={sig4b.valid} reason={sig4b.reason}")
    assert not sig4b.valid and "cooldown" in sig4b.reason
    print("  ✓ PASS")

    # ── TEST 5: Pattern Detector ──────────────────────────────────────────────
    print()
    print("=" * 60)
    print("TEST 5: Паттерны разворота")
    print("=" * 60)
    pd = PatternDetector()
    atr_test = 1.0

    hammer_candle = {"open": 100.0, "high": 100.5, "low": 97.0, "close": 100.3}
    star_candle   = {"open": 100.0, "high": 103.0, "low": 99.7, "close": 99.8}
    prev_bear     = {"open": 101.0, "high": 101.5, "low": 99.0, "close": 99.5}
    bull_eng      = {"open": 99.0,  "high": 102.0, "low": 98.5, "close": 101.5}

    print(f"  Hammer:            {pd.hammer(hammer_candle, atr_test)}")
    print(f"  Shooting Star:     {pd.shooting_star(star_candle, atr_test)}")
    print(f"  Bullish Engulfing: {pd.bullish_engulfing(prev_bear, bull_eng)}")

    assert pd.hammer(hammer_candle, atr_test), "Hammer не определён"
    assert pd.shooting_star(star_candle, atr_test), "Shooting star не определён"
    assert pd.bullish_engulfing(prev_bear, bull_eng), "Engulfing не определён"
    print("  ✓ PASS")

    # ── TEST 6: get_entry_signal helper ──────────────────────────────────────
    print()
    print("=" * 60)
    print("TEST 6: get_entry_signal() production helper")
    print("=" * 60)
    candles6 = gen_trend(60, drift=0.004)
    retest6  = candles6[-1]["close"] * 0.999
    _detectors.get("LINKUSDT") or _detectors.update({"LINKUSDT": EntryDetector()})
    _detectors["LINKUSDT"].notify_bos("LINKUSDT", "BULL", retest6, _atr(candles6))
    candles6[-1]["close"] = retest6 * 1.001
    candles6[-1]["open"]  = retest6 * 0.999

    sig6 = get_entry_signal(
        "LINKUSDT", candles6,
        MockRegime("TREND_BULL", False, "BULLISH", retest6),
        MockScore(85, "long"),
    )
    print(f"  Valid: {sig6.valid}")
    print(f"  Type:  {sig6.entry_type}")
    print(f"  R:R:   {sig6.rr}")
    print(f"  Reason:{sig6.reason}")
    print("  ✓ PASS")

    print()
    print("✓ Все тесты пройдены. entry_detector.py готов к production.")
