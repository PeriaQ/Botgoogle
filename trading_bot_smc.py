#!/usr/bin/env python3
"""
SMC Trading Bot — Smart Money Concepts поверх v8.3
====================================================
Импортирует всю инфраструктуру из trading_bot_v8_3 и переопределяет
логику сигналов на чистый SMC:

  • Market Structure — HH/HL/LH/LL → определяет тренд
  • BOS / ChoCh     — Break of Structure / Change of Character → сигнал
  • Order Blocks    — последняя up/down-свеча перед импульсным движением
  • Fair Value Gaps — трёхсвечные имбалансы
  • Liquidity Sweep — захват EQH/EQL с разворотом
  • Premium/Discount — вход только в скидочной/премиальной зоне

Claude AI валидация сохраняется с обновлённым SMC-промптом.
"""

# ── импортируем всю базу ──────────────────────────────────────────────────
# Этот модуль должен запускаться напрямую; при запуске он переопределяет
# функции сигналов из v8.3 до вызова main().
import importlib.util
import sys, types, os
from typing import Any, cast

# Подгружаем v8.3 как модуль-основу
_base_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "trading_bot_v8_3.py")
_spec = importlib.util.spec_from_file_location("trading_bot_v8_3", _base_path)
if _spec is None or _spec.loader is None:
    raise ImportError(f"Failed to load base module from {_base_path}")
_base = cast(Any, importlib.util.module_from_spec(_spec))
_spec.loader.exec_module(_base)

# Экспортируем все имена базового модуля в наш namespace
# (чтобы при запуске __main__ все глобалы были доступны)
globals().update({k: v for k, v in vars(_base).items() if not k.startswith("__")})

import numpy as np
import logging
from typing import Tuple, List, Dict, Optional
import asyncio, time, json

logger = logging.getLogger("bot")

# ═══════════════════════════════════════════════════════════════════════════
#  SYMBOL & SIZING OVERRIDES
# ═══════════════════════════════════════════════════════════════════════════

_SMC_SYMBOLS = [
    "BNB/USDT:USDT",
    "TON/USDT:USDT",
    "BTC/USDT:USDT",
    "ETH/USDT:USDT",
    "LINK/USDT:USDT",
    "AVAX/USDT:USDT",
    "INJ/USDT:USDT",
    "NEAR/USDT:USDT",
    "SUI/USDT:USDT",
    "XLM/USDT:USDT",
    "XRP/USDT:USDT",
    "SOL/USDT:USDT",
    "AAVE/USDT:USDT",
    "DYDX/USDT:USDT",
    "DOT/USDT:USDT",
]
_base.SYMBOL_TO_BINANCE.setdefault("AAVE/USDT:USDT", "AAVEUSDT")
_base.BINANCE_TO_SYMBOL.setdefault("AAVEUSDT", "AAVE/USDT:USDT")

# Переопределяем список символов
_base.SYMBOLS = _SMC_SYMBOLS
_base.SYMBOL_TO_CURRENCY = {s: s.split("/")[0].replace("1000", "") for s in _SMC_SYMBOLS}

# TON есть в дефолтном блэклисте — очищаем его, раз символы выбраны вручную
_base.SYMBOL_BLACKLIST = set()

# Размер позиции: $10 фиксировано, плечо x10
_base.TRADE_USD_BASE = 10.0
_base.TRADE_USD_MIN  = 10.0
_base.TRADE_USD_MAX  = 10.0
_base.BTC_TRADE_USD  = 10.0
_base.LEVERAGE       = 10
_base.BTC_LEVERAGE   = 10
_base.LOW_LEVERAGE   = 10  # высоковолатильный режим тоже x10

# Патчим risk_manager чтобы size() и leverage() использовали новые значения
_base.risk_manager.size = lambda data, conf, regime_mult=1.0: 10.0
_base.risk_manager.leverage = lambda data: 10

# ═══════════════════════════════════════════════════════════════════════════
#  SMC CONSTANTS
# ═══════════════════════════════════════════════════════════════════════════

SMC_OB_LOOKBACK      = int(os.getenv("SMC_OB_LOOKBACK",     "30"))   # свечей назад для поиска OB
SMC_FVG_LOOKBACK     = int(os.getenv("SMC_FVG_LOOKBACK",    "20"))   # свечей назад для FVG
SMC_SWING_LOOKBACK   = int(os.getenv("SMC_SWING_LOOKBACK",  "10"))   # свечей для swing H/L
SMC_BOS_LOOKBACK     = int(os.getenv("SMC_BOS_LOOKBACK",    "40"))   # свечей для BOS/ChoCh
SMC_SWEEP_LOOKBACK   = int(os.getenv("SMC_SWEEP_LOOKBACK",  "20"))   # свечей для sweep
SMC_MIN_SCORE        = int(os.getenv("SMC_MIN_SCORE",       "60"))   # минимальный SMC-score (повышен с 40)
SMC_OB_PROXIMITY_PCT = float(os.getenv("SMC_OB_PROXIMITY",  "0.003")) # 0.3% от OB до цены
SMC_FVG_PROXIMITY_PCT= float(os.getenv("SMC_FVG_PROXIMITY", "0.003")) # 0.3% попадание в FVG (ужесточено с 0.4%)
SMC_DISC_MAX_PCT     = float(os.getenv("SMC_DISCOUNT_MAX",  "0.45"))  # <45% range = discount (ужесточено)
SMC_PREM_MIN_PCT     = float(os.getenv("SMC_PREMIUM_MIN",   "0.55"))  # >55% range = premium (ужесточено)
SMC_RVOL_MIN         = float(os.getenv("SMC_RVOL_MIN",      "0.65"))  # мин RVOL для SMC сигнала
SMC_BREAK_MIN_ATR    = float(os.getenv("SMC_BREAK_MIN_ATR", "0.20"))  # минимум пробоя swing-уровня в ATR
SMC_DISP_BODY_ATR    = float(os.getenv("SMC_DISP_BODY_ATR", "0.35"))  # минимум тела displacement-свечи в ATR
SMC_ZONE_MAX_AGE     = int(os.getenv("SMC_ZONE_MAX_AGE",    "12"))    # возраст свежей OB/FVG зоны в свечах
SMC_OB_MAX_RETESTS   = int(os.getenv("SMC_OB_MAX_RETESTS",  "1"))     # повторные ретесты OB режем
SMC_FVG_MIN_ATR      = float(os.getenv("SMC_FVG_MIN_ATR",   "0.20"))  # минимальный размер FVG в ATR
SMC_ZONE_INVALID_PCT = float(os.getenv("SMC_ZONE_INVALID_PCT", "0.001")) # запас для invalidation зоны
SMC_MAX_RISK_USD     = float(os.getenv("SMC_MAX_RISK_USD",  "1.0"))   # риск на сделку при OB-based SL
SMC_SIDEWAYS_LONG_BLOCK = os.getenv("SMC_SIDEWAYS_LONG_BLOCK", "true").lower() == "true"
SMC_SIDEWAYS_LONG_EXCEPTION_SCORE = int(os.getenv("SMC_SIDEWAYS_LONG_EXCEPTION_SCORE", "85"))
SMC_SIDEWAYS_REQUIRE_OB_IN_RANGE = os.getenv("SMC_SIDEWAYS_REQUIRE_OB_IN_RANGE", "true").lower() == "true"
SMC_WEAK_CONF_STRONG_SCORE = int(os.getenv("SMC_WEAK_CONF_STRONG_SCORE", "85"))
SMC_VOL_CONT_RVOL_MIN = float(os.getenv("SMC_VOL_CONT_RVOL_MIN", "1.5"))
SMC_VOL_CONT_ALLOW_SIDEWAYS = os.getenv("SMC_VOL_CONT_ALLOW_SIDEWAYS", "false").lower() == "true"
SMC_VOL_CONT_RELAXED_SYMBOLS_RAW = os.getenv("SMC_VOL_CONT_RELAXED_SYMBOLS", "BTC,ETH")
SMC_REVERSAL_RELAXED_SYMBOLS_RAW = os.getenv("SMC_REVERSAL_RELAXED_SYMBOLS", "BTC,ETH")
SMC_RETEST_TOL_ATR   = float(os.getenv("SMC_RETEST_TOL_ATR", "0.35"))
SMC_RETEST_MIN_PCT   = float(os.getenv("SMC_RETEST_MIN_PCT", "0.0015"))
SMC_OB_SL_ATR_BUFFER = float(os.getenv("SMC_OB_SL_ATR_BUFFER", "0.15"))
SMC_SWEEP_SL_ATR_BUFFER = float(os.getenv("SMC_SWEEP_SL_ATR_BUFFER", "0.10"))
SMC_ENABLE_NOISY_SYMBOL_BLOCK = os.getenv("SMC_ENABLE_NOISY_SYMBOL_BLOCK", "false").lower() == "true"
SMC_NOISY_FILTER_STREAK = int(os.getenv("SMC_NOISY_FILTER_STREAK", "14"))
SMC_NOISY_STREAK_WINDOW_SEC = int(os.getenv("SMC_NOISY_STREAK_WINDOW_SEC", "5400"))
SMC_NOISY_SYMBOL_COOLDOWN_SEC = int(os.getenv("SMC_NOISY_SYMBOL_COOLDOWN_SEC", "5400"))
SMC_NOISY_SYMBOL_COOLDOWN_OVERRIDES_RAW = os.getenv("SMC_NOISY_SYMBOL_COOLDOWN_OVERRIDES", "")
SMC_NOISY_FILTER_STREAK_OVERRIDES_RAW = os.getenv("SMC_NOISY_FILTER_STREAK_OVERRIDES", "")
SMC_MAX_CONSEC_LOSSES = int(os.getenv("SMC_MAX_CONSEC_LOSSES", "2"))
SMC_SYMBOL_LOSS_COOLDOWN_SEC = int(os.getenv("SMC_SYMBOL_LOSS_COOLDOWN_SEC", "7200"))


def _parse_symbol_score_overrides(raw: str) -> Dict[str, int]:
    out: Dict[str, int] = {}
    for item in (raw or "").split(","):
        chunk = item.strip()
        if not chunk:
            continue
        if ":" not in chunk:
            continue
        key, value = chunk.split(":", 1)
        try:
            out[key.strip().upper()] = int(value.strip())
        except Exception:
            continue
    return out


def _parse_symbol_list(raw: str) -> set[str]:
    return {item.strip().upper() for item in (raw or "").split(",") if item.strip()}


SMC_NOISY_SYMBOL_COOLDOWN_OVERRIDES = _parse_symbol_score_overrides(SMC_NOISY_SYMBOL_COOLDOWN_OVERRIDES_RAW)
SMC_NOISY_FILTER_STREAK_OVERRIDES = _parse_symbol_score_overrides(SMC_NOISY_FILTER_STREAK_OVERRIDES_RAW)
SMC_VOL_CONT_RELAXED_SYMBOLS = _parse_symbol_list(SMC_VOL_CONT_RELAXED_SYMBOLS_RAW)
SMC_REVERSAL_RELAXED_SYMBOLS = _parse_symbol_list(SMC_REVERSAL_RELAXED_SYMBOLS_RAW)


SMC_SYMBOL_SCORE_OVERRIDES: Dict[str, int] = {
    "BNB": 58,
    "BTC": 60,
    "SOL": 58,
    "SUI": 58,
    "XRP": 62,
    "XLM": 60,
    "DYDX": 58,
    "DOT": 60,
}
SMC_SYMBOL_SCORE_OVERRIDES.update(
    _parse_symbol_score_overrides(os.getenv("SMC_SYMBOL_SCORE_OVERRIDES", ""))
)

# ═══════════════════════════════════════════════════════════════════════════
#  CLAUDE SMC PROMPT — переопределяем системный промпт
# ═══════════════════════════════════════════════════════════════════════════

_SMC_SYSTEM_PROMPT = """You are a strict Smart Money Concepts (SMC) trade filter.
Reply with ACCEPT or REJECT only. No explanations.

REJECT if ANY condition is true:
- No BOS or ChoCh confirmed (bos=false and choch=false)
- No valid Order Block in range (ob_in_range=false)
- side=LONG and market_structure is BEARISH or STRONG_BEARISH
- side=SHORT and market_structure is BULLISH or STRONG_BULLISH
- side=LONG and price is in Premium zone (premium=true)
- side=SHORT and price is in Discount zone (discount=true)
- No liquidity sweep before entry (sweep=false) and no FVG fill (fvg_fill=false)
- rvol < 0.6
- smc_score < 40

ACCEPT only if:
- BOS or ChoCh confirmed in correct direction
- Price retesting OB or filling FVG
- Liquidity sweep or FVG fill as inducement
- Price in Discount (LONG) or Premium (SHORT)
- rvol >= 0.6 and smc_score >= 40

If unsure: REJECT
Output one word only: ACCEPT or REJECT"""

# Патчим системный промпт в модуле claude_integration если он загружен
try:
    import sys as _sys
    _claude_mod = _sys.modules.get("claude_integration") or _sys.modules.get("trading_bot_v8_3.claude_integration")
    if _claude_mod and hasattr(_claude_mod, "_SYSTEM_PROMPT"):
        setattr(_claude_mod, "_SYSTEM_PROMPT", _SMC_SYSTEM_PROMPT)
except Exception:
    pass


# ═══════════════════════════════════════════════════════════════════════════
#  SMC CORE FUNCTIONS
# ═══════════════════════════════════════════════════════════════════════════

def _avg_true_range(highs: np.ndarray, lows: np.ndarray, closes: np.ndarray, period: int = 14) -> float:
    if len(closes) < 2:
        return 0.0
    start = max(1, len(closes) - period)
    prev_close = closes[start - 1:len(closes) - 1]
    tr = np.maximum(
        highs[start:] - lows[start:],
        np.maximum(np.abs(highs[start:] - prev_close), np.abs(lows[start:] - prev_close)),
    )
    return float(np.mean(tr)) if len(tr) > 0 else 0.0


def _has_displacement_break(
    side: str,
    level: float,
    last_open: float,
    last_high: float,
    last_low: float,
    last_close: float,
    atr: float,
) -> bool:
    if atr <= 0:
        return False
    candle_range = max(last_high - last_low, 1e-10)
    candle_body = abs(last_close - last_open)
    close_near_extreme = (
        (last_close - last_low) / candle_range >= 0.60
        if side == "LONG"
        else (last_high - last_close) / candle_range >= 0.60
    )
    break_distance = (last_close - level) if side == "LONG" else (level - last_close)
    directional_close = last_close > last_open if side == "LONG" else last_close < last_open
    return (
        directional_close
        and close_near_extreme
        and break_distance >= atr * SMC_BREAK_MIN_ATR
        and candle_body >= atr * SMC_DISP_BODY_ATR
    )

def _swing_highs_lows(highs: np.ndarray, lows: np.ndarray, n: int = 5) -> Tuple[List[int], List[int]]:
    """Возвращает индексы swing highs и swing lows.
    Swing high: highs[i] > max(highs[i-n:i]) AND highs[i] > max(highs[i+1:i+n+1])
    """
    sh, sl = [], []
    length = len(highs)
    for i in range(n, length - n):
        if highs[i] == max(highs[max(0, i-n):i+n+1]):
            sh.append(i)
        if lows[i] == min(lows[max(0, i-n):i+n+1]):
            sl.append(i)
    return sh, sl


def detect_smc_market_structure(
    opens: np.ndarray,
    highs: np.ndarray,
    lows: np.ndarray,
    closes: np.ndarray,
    lookback: int = 40,
) -> Dict:
    """
    Определяет рыночную структуру SMC: HH/HL/LH/LL + BOS/ChoCh.

    Returns dict:
        structure:  'BULLISH' | 'BEARISH' | 'RANGING'
        bos_long:   True — слом медвежьей структуры (BOS вверх)
        bos_short:  True — слом бычьей структуры (BOS вниз)
        choch_long: True — смена характера (ChoCh → разворот вверх)
        choch_short:True — смена характера (ChoCh → разворот вниз)
        last_bos_price: float — цена последнего BOS/ChoCh
        prev_swing_high: float
        prev_swing_low:  float
    """
    result = {
        "structure":       "RANGING",
        "bos_long":        False,
        "bos_short":       False,
        "choch_long":      False,
        "choch_short":     False,
        "last_bos_price":  0.0,
        "prev_swing_high": 0.0,
        "prev_swing_low":  0.0,
        "displacement_long": False,
        "displacement_short": False,
        "break_atr":       0.0,
    }
    try:
        n = min(lookback, len(highs))
        if n < 10:
            return result
        o = opens[-n:]
        h = highs[-n:]
        l = lows[-n:]
        c = closes[-n:]
        atr = _avg_true_range(h, l, c, period=min(14, len(c) - 1))
        if atr <= 0:
            return result

        sh_idx, sl_idx = _swing_highs_lows(h, l, n=3)
        if len(sh_idx) < 2 or len(sl_idx) < 2:
            return result

        # Последние 2 swing highs и lows
        sh2 = [float(h[i]) for i in sh_idx[-2:]]
        sl2 = [float(l[i]) for i in sl_idx[-2:]]
        last_close = float(c[-1])

        result["prev_swing_high"] = sh2[-1]
        result["prev_swing_low"]  = sl2[-1]

        # Структура: HH/HL = BULLISH, LH/LL = BEARISH
        hh = sh2[1] > sh2[0]
        hl = sl2[1] > sl2[0]
        lh = sh2[1] < sh2[0]
        ll = sl2[1] < sl2[0]

        if hh and hl:
            result["structure"] = "BULLISH"
        elif lh and ll:
            result["structure"] = "BEARISH"
        else:
            result["structure"] = "RANGING"

        # BOS LONG: нужен не просто пробой, а displacement выше swing high
        if last_close > sh2[-1]:
            displacement_long = _has_displacement_break("LONG", sh2[-1], float(o[-1]), float(h[-1]), float(l[-1]), last_close, atr)
            result["break_atr"] = round((last_close - sh2[-1]) / atr, 4)
            result["displacement_long"] = displacement_long
            if displacement_long:
                result["bos_long"]       = True
                result["last_bos_price"] = sh2[-1]

        # BOS SHORT: нужен не просто пробой, а displacement ниже swing low
        if last_close < sl2[-1]:
            displacement_short = _has_displacement_break("SHORT", sl2[-1], float(o[-1]), float(h[-1]), float(l[-1]), last_close, atr)
            result["break_atr"] = round((sl2[-1] - last_close) / atr, 4)
            result["displacement_short"] = displacement_short
            if displacement_short:
                result["bos_short"]      = True
                result["last_bos_price"] = sl2[-1]

        # ChoCh LONG: разворот допускаем только с displacement
        if not result["bos_long"] and (lh or result["structure"] == "RANGING") and last_close > sh2[-1] * 0.999:
            displacement_long = _has_displacement_break("LONG", sh2[-1], float(o[-1]), float(h[-1]), float(l[-1]), last_close, atr)
            result["break_atr"] = round((last_close - sh2[-1]) / atr, 4)
            result["displacement_long"] = displacement_long
            if displacement_long:
                result["choch_long"]     = True
                result["last_bos_price"] = sh2[-1]

        # ChoCh SHORT: разворот допускаем только с displacement
        if not result["bos_short"] and (hl or result["structure"] == "RANGING") and last_close < sl2[-1] * 1.001:
            displacement_short = _has_displacement_break("SHORT", sl2[-1], float(o[-1]), float(h[-1]), float(l[-1]), last_close, atr)
            result["break_atr"] = round((sl2[-1] - last_close) / atr, 4)
            result["displacement_short"] = displacement_short
            if displacement_short:
                result["choch_short"]    = True
                result["last_bos_price"] = sl2[-1]

    except Exception as e:
        logger.debug("detect_smc_market_structure: %s", e)

    return result


def find_order_blocks(
    opens: np.ndarray,
    highs: np.ndarray,
    lows: np.ndarray,
    closes: np.ndarray,
    side: str,
    lookback: int = 30,
) -> Optional[Dict]:
    """
    Ищет последний валидный Order Block для заданного side.

    Bullish OB: последняя медвежья свеча (close < open) перед сильным бычьим импульсом
    Bearish OB: последняя бычья свеча (close > open) перед сильным медвежьим импульсом

    Returns: {"top": float, "bottom": float, "index": int} или None
    """
    try:
        n = min(lookback, len(closes) - 2)
        if n < 5:
            return None

        o = opens[-n-1:-1]
        h = highs[-n-1:-1]
        l = lows[-n-1:-1]
        c = closes[-n-1:-1]

        atr = _avg_true_range(h, l, c, period=min(14, len(c) - 1))
        impulse_min = atr * 1.5

        if side == "LONG":
            # Ищем bullish OB: медвежья свеча, за которой идёт бычий импульс
            for i in range(len(c) - 2, 0, -1):
                bearish = c[i] < o[i]
                if not bearish:
                    continue
                age = len(c) - 1 - i
                if age > SMC_ZONE_MAX_AGE:
                    continue
                # Следующие 1-3 свечи — бычий импульс
                nxt_move = float(max(c[i+1:i+4])) - float(c[i]) if i+4 <= len(c) else float(c[-1]) - float(c[i])
                if nxt_move > impulse_min:
                    zone_top = float(max(o[i], c[i]))
                    zone_bottom = float(min(o[i], c[i]))
                    future_start = min(i + 2, len(c))
                    invalidated = any(float(l[k]) < zone_bottom * (1 - SMC_ZONE_INVALID_PCT) for k in range(future_start, len(c)))
                    retests = sum(1 for k in range(future_start, len(c)) if float(l[k]) <= zone_top and float(h[k]) >= zone_bottom)
                    if invalidated or retests > SMC_OB_MAX_RETESTS:
                        continue
                    return {
                        "top":    zone_top,
                        "bottom": zone_bottom,
                        "index":  i,
                        "age":    age,
                        "retests": retests,
                    }
        else:  # SHORT — bearish OB
            for i in range(len(c) - 2, 0, -1):
                bullish = c[i] > o[i]
                if not bullish:
                    continue
                age = len(c) - 1 - i
                if age > SMC_ZONE_MAX_AGE:
                    continue
                nxt_move = float(c[i]) - float(min(c[i+1:i+4])) if i+4 <= len(c) else float(c[i]) - float(c[-1])
                if nxt_move > impulse_min:
                    zone_top = float(max(o[i], c[i]))
                    zone_bottom = float(min(o[i], c[i]))
                    future_start = min(i + 2, len(c))
                    invalidated = any(float(h[k]) > zone_top * (1 + SMC_ZONE_INVALID_PCT) for k in range(future_start, len(c)))
                    retests = sum(1 for k in range(future_start, len(c)) if float(l[k]) <= zone_top and float(h[k]) >= zone_bottom)
                    if invalidated or retests > SMC_OB_MAX_RETESTS:
                        continue
                    return {
                        "top":    zone_top,
                        "bottom": zone_bottom,
                        "index":  i,
                        "age":    age,
                        "retests": retests,
                    }
    except Exception as e:
        logger.debug("find_order_blocks(%s): %s", side, e)
    return None


def find_fvg(
    highs: np.ndarray,
    lows: np.ndarray,
    closes: np.ndarray,
    side: str,
    lookback: int = 20,
) -> Optional[Dict]:
    """
    Fair Value Gap: трёхсвечный имбаланс.

    Bullish FVG: low[i+2] > high[i]   (gap вверх между свечами i и i+2)
    Bearish FVG: high[i+2] < low[i]   (gap вниз)

    Returns: {"top": float, "bottom": float} или None
    """
    try:
        n = min(lookback, len(closes) - 2)
        if n < 3:
            return None
        h = highs[-(n+2):]
        l = lows[-(n+2):]
        c = closes[-(n+2):]
        atr = _avg_true_range(h, l, c, period=min(14, len(c) - 1))
        if atr <= 0:
            return None

        # Ищем самый свежий FVG
        for i in range(len(h) - 3, -1, -1):
            if side == "LONG":
                # Bullish FVG: candle[i+2].low > candle[i].high
                if l[i+2] > h[i]:
                    gap_bottom = float(h[i])
                    gap_top = float(l[i+2])
                    if gap_top - gap_bottom < atr * SMC_FVG_MIN_ATR:
                        continue
                    age = len(h) - 1 - (i + 2)
                    if age > SMC_ZONE_MAX_AGE:
                        continue
                    if any(float(l[k]) <= gap_bottom * (1 - SMC_ZONE_INVALID_PCT) for k in range(i + 3, len(h))):
                        continue
                    return {"top": gap_top, "bottom": gap_bottom, "age": age}
            else:
                # Bearish FVG: candle[i+2].high < candle[i].low
                if h[i+2] < l[i]:
                    gap_top = float(l[i])
                    gap_bottom = float(h[i+2])
                    if gap_top - gap_bottom < atr * SMC_FVG_MIN_ATR:
                        continue
                    age = len(h) - 1 - (i + 2)
                    if age > SMC_ZONE_MAX_AGE:
                        continue
                    if any(float(h[k]) >= gap_top * (1 + SMC_ZONE_INVALID_PCT) for k in range(i + 3, len(h))):
                        continue
                    return {"top": gap_top, "bottom": gap_bottom, "age": age}
    except Exception as e:
        logger.debug("find_fvg(%s): %s", side, e)
    return None


def detect_liquidity_sweep(
    highs: np.ndarray,
    lows: np.ndarray,
    closes: np.ndarray,
    side: str,
    lookback: int = 20,
) -> bool:
    """
    Определяет захват ликвидности (sweep):

    Для LONG: цена взяла EQL (равные минимумы) и развернулась вверх.
    Для SHORT: цена взяла EQH (равные максимумы) и развернулась вниз.

    EQL/EQH = две или более свечи с близкими экстремумами (tolerance 0.05% ATR).
    Sweep = пробой уровня + закрытие обратно.
    """
    try:
        n = min(lookback, len(closes))
        if n < 5:
            return False
        h = highs[-n:]
        l = lows[-n:]
        c = closes[-n:]

        atr = float(np.mean(np.abs(np.diff(c[-10:])))) if len(c) >= 10 else float(np.std(c)) * 0.5
        tol = atr * 0.3

        if side == "LONG":
            # Ищем EQL: два минимума с разницей < tol
            for i in range(len(l) - 3, 0, -1):
                for j in range(i - 1, max(0, i - 6), -1):
                    if abs(l[i] - l[j]) < tol:
                        eq_level = (l[i] + l[j]) / 2.0
                        # Sweep: последняя свеча пробила уровень и закрылась выше
                        last_low   = float(l[-1])
                        last_close = float(c[-1])
                        if last_low < eq_level and last_close > eq_level:
                            return True
        else:  # SHORT
            for i in range(len(h) - 3, 0, -1):
                for j in range(i - 1, max(0, i - 6), -1):
                    if abs(h[i] - h[j]) < tol:
                        eq_level   = (h[i] + h[j]) / 2.0
                        last_high  = float(h[-1])
                        last_close = float(c[-1])
                        if last_high > eq_level and last_close < eq_level:
                            return True
    except Exception as e:
        logger.debug("detect_liquidity_sweep(%s): %s", side, e)
    return False


def detect_liquidity_sweep_info(
    highs: np.ndarray,
    lows: np.ndarray,
    closes: np.ndarray,
    side: str,
    lookback: int = 20,
) -> Optional[Dict[str, float]]:
    try:
        n = min(lookback, len(closes))
        if n < 5:
            return None
        h = highs[-n:]
        l = lows[-n:]
        c = closes[-n:]

        atr = float(np.mean(np.abs(np.diff(c[-10:])))) if len(c) >= 10 else float(np.std(c)) * 0.5
        tol = atr * 0.3

        if side == "LONG":
            for i in range(len(l) - 3, 0, -1):
                for j in range(i - 1, max(0, i - 6), -1):
                    if abs(l[i] - l[j]) < tol:
                        eq_level = float((l[i] + l[j]) / 2.0)
                        last_low = float(l[-1])
                        last_close = float(c[-1])
                        if last_low < eq_level and last_close > eq_level:
                            return {"level": eq_level, "extreme": last_low}
        else:
            for i in range(len(h) - 3, 0, -1):
                for j in range(i - 1, max(0, i - 6), -1):
                    if abs(h[i] - h[j]) < tol:
                        eq_level = float((h[i] + h[j]) / 2.0)
                        last_high = float(h[-1])
                        last_close = float(c[-1])
                        if last_high > eq_level and last_close < eq_level:
                            return {"level": eq_level, "extreme": last_high}
    except Exception as e:
        logger.debug("detect_liquidity_sweep_info(%s): %s", side, e)
    return None


def premium_discount_zone(
    highs: np.ndarray,
    lows: np.ndarray,
    price: float,
    lookback: int = 40,
) -> Dict:
    """
    Определяет положение цены в Premium/Discount зоне последнего свинга.

    Equilibrium = 50% от диапазона High-Low.
    Discount: price < 50% (LONG зона).
    Premium:  price > 50% (SHORT зона).

    Returns: {"premium": bool, "discount": bool, "pct": float}
    """
    try:
        n = min(lookback, len(highs))
        if n < 5:
            return {"premium": False, "discount": False, "pct": 0.5}
        h = float(np.max(highs[-n:]))
        l = float(np.min(lows[-n:]))
        rng = h - l
        if rng < 1e-10:
            return {"premium": False, "discount": False, "pct": 0.5}
        pct = (price - l) / rng
        return {
            "premium":  pct > SMC_PREM_MIN_PCT,
            "discount": pct < SMC_DISC_MAX_PCT,
            "pct":      round(pct, 4),
        }
    except Exception as e:
        logger.debug("premium_discount_zone: %s", e)
        return {"premium": False, "discount": False, "pct": 0.5}


def soft_retest_acceptance(
    side: str,
    highs: np.ndarray,
    lows: np.ndarray,
    closes: np.ndarray,
    level: float,
    atr: float,
) -> bool:
    if level <= 0 or len(closes) < 2:
        return False
    tol = max(float(atr) * SMC_RETEST_TOL_ATR, abs(level) * SMC_RETEST_MIN_PCT)
    recent_n = min(3, len(closes))
    recent_high = float(np.max(highs[-recent_n:]))
    recent_low = float(np.min(lows[-recent_n:]))
    last_close = float(closes[-1])

    if side == "LONG":
        touched = recent_low <= level + tol
        accepted = last_close >= level and recent_high >= level
        return touched and accepted

    touched = recent_high >= level - tol
    accepted = last_close <= level and recent_low <= level
    return touched and accepted


def compute_smc_score(
    ms: Dict,
    ob: Optional[Dict],
    fvg: Optional[Dict],
    sweep: bool,
    pd_zone: Dict,
    price: float,
    side: str,
    rvol: float,
) -> Tuple[int, List[str]]:
    """
    SMC Entry Score (0-100+):

      BOS/ChoCh:    +30  (основной сигнал)
      Order Block:  +25  (цена в зоне OB)
      FVG fill:     +20  (цена попала в FVG)
      Liq Sweep:    +20  (inducement подтверждён)
      Premium/Disc: +15  (правильная зона)
      RVOL >1.0:    +10  (объём подтверждает)
      RVOL >1.5:    +15

    Штрафы:
      Против структуры: -30
      Против P/D зоны:  -20
    """
    score = 0
    reasons: List[str] = []

    try:
        # BOS / ChoCh
        if side == "LONG":
            if ms.get("bos_long"):
                score += 30; reasons.append("BOS_LONG+30")
            elif ms.get("choch_long"):
                score += 30; reasons.append("CHOCH_LONG+30")
            if ms.get("displacement_long"):
                score += 10; reasons.append(f"DISP_LONG+10({ms.get('break_atr', 0.0):.2f}ATR)")
            # Против структуры
            if ms.get("structure") in ("BEARISH",) and not ms.get("bos_long") and not ms.get("choch_long"):
                score -= 30; reasons.append("AGAINST_STRUCT-30")
        else:  # SHORT
            if ms.get("bos_short"):
                score += 30; reasons.append("BOS_SHORT+30")
            elif ms.get("choch_short"):
                score += 30; reasons.append("CHOCH_SHORT+30")
            if ms.get("displacement_short"):
                score += 10; reasons.append(f"DISP_SHORT+10({ms.get('break_atr', 0.0):.2f}ATR)")
            if ms.get("structure") in ("BULLISH",) and not ms.get("bos_short") and not ms.get("choch_short"):
                score -= 30; reasons.append("AGAINST_STRUCT-30")

        # Order Block
        if ob:
            ob_top = ob.get("top", 0.0)
            ob_bot = ob.get("bottom", 0.0)
            in_ob  = ob_bot * (1 - SMC_OB_PROXIMITY_PCT) <= price <= ob_top * (1 + SMC_OB_PROXIMITY_PCT)
            if in_ob:
                score += 25; reasons.append(f"OB_IN_RANGE+25({ob_bot:.4f}-{ob_top:.4f})")
            else:
                reasons.append(f"OB_MISS({ob_bot:.4f}-{ob_top:.4f})")

        # FVG fill
        if fvg:
            fvg_top = fvg.get("top", 0.0)
            fvg_bot = fvg.get("bottom", 0.0)
            in_fvg  = fvg_bot * (1 - SMC_FVG_PROXIMITY_PCT) <= price <= fvg_top * (1 + SMC_FVG_PROXIMITY_PCT)
            if in_fvg:
                score += 20; reasons.append(f"FVG_FILL+20({fvg_bot:.4f}-{fvg_top:.4f})")

        # Liquidity Sweep
        if sweep:
            score += 20; reasons.append("LIQ_SWEEP+20")

        # Premium/Discount
        if side == "LONG":
            if pd_zone.get("discount"):
                score += 15; reasons.append(f"DISCOUNT+15(pct={pd_zone['pct']:.2f})")
            elif pd_zone.get("premium"):
                score -= 20; reasons.append(f"PREMIUM_LONG-20(pct={pd_zone['pct']:.2f})")
        else:  # SHORT
            if pd_zone.get("premium"):
                score += 15; reasons.append(f"PREMIUM+15(pct={pd_zone['pct']:.2f})")
            elif pd_zone.get("discount"):
                score -= 20; reasons.append(f"DISCOUNT_SHORT-20(pct={pd_zone['pct']:.2f})")

        # RVOL
        if rvol >= 1.5:
            score += 15; reasons.append(f"RVOL_HIGH+15({rvol:.2f})")
        elif rvol >= 1.0:
            score += 10; reasons.append(f"RVOL_OK+10({rvol:.2f})")
        elif rvol < SMC_RVOL_MIN:
            score -= 10; reasons.append(f"RVOL_LOW-10({rvol:.2f})")

    except Exception as e:
        logger.error("compute_smc_score: %s", e)

    return score, reasons


# ═══════════════════════════════════════════════════════════════════════════
#  SMC SIGNAL SCAN — заменяем scan_signals из v8.3
# ═══════════════════════════════════════════════════════════════════════════

# Кэш SMC структур по символам
_scan_counter: int = 0
_smc_cache: Dict[str, Dict] = {}
_smc_cache_ts: Dict[str, float] = {}
SMC_CACHE_TTL = 30  # секунд

# Дедупликация сигналов: не повторяем open_trade для того же символа+стороны в течение 60 сек
_smc_last_attempt: Dict[str, float] = {}   # key = "SYMBOL:SIDE"
SMC_SIGNAL_COOLDOWN = 60  # секунд между попытками открыть одну и ту же позицию

# Подавление лог-спама: один и тот же заблокированный сигнал не логируем чаще 1 раза в 60 сек
_smc_last_log: Dict[str, float] = {}       # key = "SYMBOL:SIDE:SCORE"
SMC_LOG_COOLDOWN = 60  # секунд

_smc_loss_streaks: Dict[str, int] = {}
_smc_loss_block_until: Dict[str, float] = {}
_smc_filter_streaks: Dict[str, int] = {}
_smc_filter_last_ts: Dict[str, float] = {}
_smc_noise_block_until: Dict[str, float] = {}


def _smc_symbol_base(symbol: str) -> str:
    return symbol.split("/")[0].replace("1000", "").upper()


def _smc_threshold_for_symbol(symbol: str) -> int:
    return max(SMC_MIN_SCORE, SMC_SYMBOL_SCORE_OVERRIDES.get(_smc_symbol_base(symbol), SMC_MIN_SCORE))


def _smc_noisy_cooldown_for_symbol(symbol: str) -> int:
    return SMC_NOISY_SYMBOL_COOLDOWN_OVERRIDES.get(_smc_symbol_base(symbol), SMC_NOISY_SYMBOL_COOLDOWN_SEC)


def _smc_noisy_streak_limit_for_symbol(symbol: str) -> int:
    return SMC_NOISY_FILTER_STREAK_OVERRIDES.get(_smc_symbol_base(symbol), SMC_NOISY_FILTER_STREAK)


def _smc_reset_filter_streak(symbol: str) -> None:
    _smc_filter_streaks[symbol] = 0
    _smc_filter_last_ts[symbol] = time.time()
    _smc_noise_block_until.pop(symbol, None)


def _smc_track_filtered_signal(symbol: str, reason: str) -> None:
    if not SMC_ENABLE_NOISY_SYMBOL_BLOCK:
        _smc_filter_streaks[symbol] = 0
        _smc_filter_last_ts[symbol] = time.time()
        _smc_noise_block_until.pop(symbol, None)
        return
    now = time.time()
    if now - _smc_filter_last_ts.get(symbol, 0) > SMC_NOISY_STREAK_WINDOW_SEC:
        _smc_filter_streaks[symbol] = 0
    _smc_filter_last_ts[symbol] = now
    streak = _smc_filter_streaks.get(symbol, 0) + 1
    _smc_filter_streaks[symbol] = streak
    streak_limit = _smc_noisy_streak_limit_for_symbol(symbol)
    if streak >= streak_limit:
        cooldown_sec = _smc_noisy_cooldown_for_symbol(symbol)
        until = now + cooldown_sec
        _smc_noise_block_until[symbol] = until
        _base.cooldown_map[symbol] = max(_base.cooldown_map.get(symbol, 0), until)
        logger.warning(
            "🚫 SMC NOISY_SYMBOL_BLOCK %s streak=%d limit=%d reason=%s cooldown=%ds",
            symbol, streak, streak_limit, reason, cooldown_sec,
        )
        _smc_filter_streaks[symbol] = 0


async def scan_signals():  # noqa: F811  (переопределяем функцию базового модуля)
    """SMC-версия scan_signals. Полностью заменяет RSI/HYBRID логику."""
    global _scan_counter
    _scan_counter += 1

    _current_hour_utc = _base.datetime.now(_base.timezone.utc).hour

    if _scan_counter % _base.CANDLE_LOG_INTERVAL == 0:
        counts = {
            s.split("/")[0]: (
                f"{len(_base.ohlcv_cache.get(s, []))}/"
                f"{len(_base.ohlcv_htf_cache.get(s, []))}"
            )
            for s in _base.SYMBOLS
        }
        logger.info(
            "SMC CANDLE_COUNTS: %s",
            " | ".join(f"{k}={v}" for k, v in counts.items()),
        )

    for symbol in _base.SYMBOLS:
        _sym_base = symbol.split("/")[0].replace("1000", "").upper()
        if _sym_base in _base.SYMBOL_BLACKLIST:
            continue
        if _current_hour_utc in _base.BLOCKED_HOURS_UTC:
            if _scan_counter % 60 == 1:
                logger.info("🕐 HOUR_BLOCK UTC=%d blocked", _current_hour_utc)
            continue

        d = _base.latest_indicators.get(symbol)
        if not d:
            continue

        if symbol in _base.positions:
            continue

        if time.time() < _base._bad_rsi_skip.get(symbol, 0):
            continue

        # Cooldown check
        cd_until = _base.cooldown_map.get(symbol, 0)
        if time.time() < cd_until:
            continue

        loss_block_until = _smc_loss_block_until.get(symbol, 0)
        if time.time() < loss_block_until:
            continue

        if SMC_ENABLE_NOISY_SYMBOL_BLOCK:
            noisy_block_until = _smc_noise_block_until.get(symbol, 0)
            if time.time() < noisy_block_until:
                continue

        # ── получаем OHLCV данные ────────────────────────────────────────
        ohlcv = _base.ohlcv_cache.get(symbol, [])
        ohlcv_htf = _base.ohlcv_htf_cache.get(symbol, [])

        # Используем HTF (15m) для SMC структуры — больше смысла
        src = ohlcv_htf if len(ohlcv_htf) >= 20 else ohlcv
        if len(src) < 20:
            continue

        try:
            arr_o = np.array([float(c[1]) for c in src], dtype=float)
            arr_h = np.array([float(c[2]) for c in src], dtype=float)
            arr_l = np.array([float(c[3]) for c in src], dtype=float)
            arr_c = np.array([float(c[4]) for c in src], dtype=float)
        except Exception:
            continue

        price  = float(d.get("price", arr_c[-1]))
        rvol   = float(d.get("rvol", 1.0))
        delta  = _base._get_tick_delta(symbol)

        # ── SMC анализ (кэшируем 30 сек) ────────────────────────────────
        now = time.time()
        if now - _smc_cache_ts.get(symbol, 0) > SMC_CACHE_TTL:
            ms   = detect_smc_market_structure(arr_o, arr_h, arr_l, arr_c, SMC_BOS_LOOKBACK)
            _smc_cache[symbol] = ms
            _smc_cache_ts[symbol] = now
        else:
            ms = _smc_cache.get(symbol, {})

        pd_zone = premium_discount_zone(arr_h, arr_l, price, lookback=40)

        def _regime_allows(candidate_side: str) -> bool:
            if candidate_side == "LONG" and _base.current_regime in ("STRONG_BEARISH", "BEARISH"):
                return False
            if candidate_side == "SHORT" and _base.current_regime in ("STRONG_BULLISH", "BULLISH"):
                return False
            return True

        symbol_base = _smc_symbol_base(symbol)
        side_setups: Dict[str, Dict[str, Any]] = {}
        side_diagnostics: Dict[str, Dict[str, Any]] = {}
        for candidate_side in ("LONG", "SHORT"):
            bos = bool(ms.get("bos_long" if candidate_side == "LONG" else "bos_short"))
            choch = bool(ms.get("choch_long" if candidate_side == "LONG" else "choch_short"))
            displacement = bool(ms.get("displacement_long" if candidate_side == "LONG" else "displacement_short"))
            structure = ms.get("structure")
            trend_structure_ok = structure == ("BULLISH" if candidate_side == "LONG" else "BEARISH")
            reversal_structure_ok = structure in (("BEARISH", "RANGING") if candidate_side == "LONG" else ("BULLISH", "RANGING"))
            zone_ok = pd_zone.get("discount") if candidate_side == "LONG" else pd_zone.get("premium")
            ob_i = find_order_blocks(arr_o, arr_h, arr_l, arr_c, candidate_side, SMC_OB_LOOKBACK)
            fvg_i = find_fvg(arr_h, arr_l, arr_c, candidate_side, SMC_FVG_LOOKBACK)
            sweep_info_i = detect_liquidity_sweep_info(arr_h, arr_l, arr_c, candidate_side, SMC_SWEEP_LOOKBACK)
            sweep_i = bool(sweep_info_i)
            score_i, score_reasons_i = compute_smc_score(
                ms=ms, ob=ob_i, fvg=fvg_i, sweep=sweep_i,
                pd_zone=pd_zone, price=price, side=candidate_side, rvol=rvol,
            )
            continuation_ok = (
                _regime_allows(candidate_side)
                and bos
                and trend_structure_ok
                and rvol >= SMC_RVOL_MIN
                and (zone_ok or bool(ob_i) or bool(fvg_i))
            )
            reversal_zone_confirmed = bool(ob_i) or bool(fvg_i)
            relaxed_reversal_symbol = symbol_base in SMC_REVERSAL_RELAXED_SYMBOLS
            rvol_ok = rvol >= SMC_RVOL_MIN
            reversal_ok = (
                _regime_allows(candidate_side)
                and choch
                and reversal_structure_ok
                and zone_ok
                and sweep_i
                and rvol_ok
                and (reversal_zone_confirmed or relaxed_reversal_symbol)
            )
            side_diagnostics[candidate_side] = {
                "continuation_ok": continuation_ok,
                "reversal_ok": reversal_ok,
                "bos": bos,
                "choch": choch,
                "zone_ok": zone_ok,
                "sweep": sweep_i,
                "rvol_ok": rvol_ok,
                "reversal_zone_confirmed": reversal_zone_confirmed,
                "relaxed_reversal_symbol": relaxed_reversal_symbol,
                "trend_structure_ok": trend_structure_ok,
                "reversal_structure_ok": reversal_structure_ok,
            }
            if continuation_ok or reversal_ok:
                pipeline = "continuation" if continuation_ok and (not reversal_ok or bos) else "reversal"
                pipeline_rank = 2 if pipeline == "continuation" else 1
                delta_bias = 1 if ((candidate_side == "LONG" and delta >= 0) or (candidate_side == "SHORT" and delta < 0)) else 0
                side_setups[candidate_side] = {
                    "side": candidate_side,
                    "pipeline": pipeline,
                    "pipeline_rank": pipeline_rank,
                    "delta_bias": delta_bias,
                    "ob": ob_i,
                    "fvg": fvg_i,
                    "sweep_info": sweep_info_i,
                    "sweep": sweep_i,
                    "smc_score": score_i,
                    "score_reasons": score_reasons_i,
                    "zone_ok": zone_ok,
                    "relaxed_reversal_symbol": relaxed_reversal_symbol,
                    "bos": bos,
                    "choch": choch,
                    "displacement": displacement,
                }

        if not side_setups:
            if _scan_counter % 6 == 1:
                _sh = ms.get("prev_swing_high", 0.0)
                _sl = ms.get("prev_swing_low", 0.0)
                _pct_to_sh = (_sh / price - 1) * 100 if _sh and price else 0
                _pct_to_sl = (price / _sl - 1) * 100 if _sl and price else 0
                logger.info(
                    "🔍 SMC_SCAN %s struct=%s RVOL=%.2f | to_BOS_L=+%.2f%% to_BOS_S=-%.2f%% — no trigger",
                    symbol, ms.get("structure", "?"), rvol,
                    _pct_to_sh, _pct_to_sl,
                )
                if symbol_base in SMC_REVERSAL_RELAXED_SYMBOLS:
                    for candidate_side in ("LONG", "SHORT"):
                        diag = side_diagnostics.get(candidate_side, {})
                        logger.info(
                            "🧭 SMC_REV_DEBUG %s %s | choch=%s zone=%s sweep=%s rvol_ok=%s ob_fvg=%s relaxed=%s rev_struct=%s cont_ok=%s rev_ok=%s",
                            symbol,
                            candidate_side,
                            diag.get("choch"),
                            diag.get("zone_ok"),
                            diag.get("sweep"),
                            diag.get("rvol_ok"),
                            diag.get("reversal_zone_confirmed"),
                            diag.get("relaxed_reversal_symbol"),
                            diag.get("reversal_structure_ok"),
                            diag.get("continuation_ok"),
                            diag.get("reversal_ok"),
                        )
            continue

        selected_setup = max(
            side_setups.values(),
            key=lambda setup: (setup["smc_score"], setup["pipeline_rank"], setup["delta_bias"]),
        )
        side = selected_setup["side"]
        ob = selected_setup["ob"]
        fvg = selected_setup["fvg"]
        sweep_info = selected_setup["sweep_info"]
        sweep = selected_setup["sweep"]
        smc_score = selected_setup["smc_score"]
        score_reasons = selected_setup["score_reasons"]
        signal_pipeline = selected_setup["pipeline"]

        # Подавляем лог-спам: одинаковый заблокированный сигнал не чаще 1 раза в 60 сек
        _log_key = f"{symbol}:{side}:{smc_score}"
        _log_now = time.time()
        _should_log = _log_now - _smc_last_log.get(_log_key, 0) > SMC_LOG_COOLDOWN
        symbol_threshold = _smc_threshold_for_symbol(symbol)
        if _should_log:
            _smc_last_log[_log_key] = _log_now
            logger.info(
                "📐 SMC %s %s | pipeline=%s struct=%s BOS_L=%s BOS_S=%s ChoCh_L=%s ChoCh_S=%s "
                "OB=%s FVG=%s sweep=%s dispL=%s dispS=%s disc=%s prem=%s RVOL=%.2f score=%d [%s]",
                symbol, side,
                signal_pipeline,
                ms.get("structure", "?"),
                ms.get("bos_long"), ms.get("bos_short"),
                ms.get("choch_long"), ms.get("choch_short"),
                bool(ob), bool(fvg), sweep,
                ms.get("displacement_long"), ms.get("displacement_short"),
                pd_zone.get("discount"), pd_zone.get("premium"),
                rvol, smc_score,
                ", ".join(score_reasons) if score_reasons else "-",
            )

        if smc_score < symbol_threshold:
            if _should_log:
                logger.info("⚠️ SMC_SKIP %s %s score=%d < %d", symbol, side, smc_score, symbol_threshold)
            _smc_track_filtered_signal(symbol, "score")
            continue

        # ── RVOL минимум ─────────────────────────────────────────────────
        if rvol < SMC_RVOL_MIN:
            if _should_log:
                logger.info("🚫 SMC RVOL_SKIP %s %s rvol=%.2f < %.2f", symbol, side, rvol, SMC_RVOL_MIN)
            continue

        # ── Обязательное условие: хотя бы одно подтверждение ─────────────
        # (OB in range ИЛИ FVG fill ИЛИ Sweep)
        ob_in_range = False
        if ob:
            ob_top = ob.get("top", 0.0)
            ob_bot = ob.get("bottom", 0.0)
            ob_in_range = ob_bot * (1 - SMC_OB_PROXIMITY_PCT) <= price <= ob_top * (1 + SMC_OB_PROXIMITY_PCT)

        fvg_fill = False
        if fvg:
            fvg_top = fvg.get("top", 0.0)
            fvg_bot = fvg.get("bottom", 0.0)
            fvg_fill = fvg_bot * (1 - SMC_FVG_PROXIMITY_PCT) <= price <= fvg_top * (1 + SMC_FVG_PROXIMITY_PCT)

        # ── Минимум 2 подтверждения из {OB_in_range, FVG_fill, Sweep} ────
        confirmations = sum([ob_in_range, fvg_fill, sweep])
        bos_aligned = (
            (side == "LONG" and ms.get("bos_long"))
            or (side == "SHORT" and ms.get("bos_short"))
        )
        displacement_aligned = (
            (side == "LONG" and ms.get("displacement_long"))
            or (side == "SHORT" and ms.get("displacement_short"))
        )
        structure_aligned = (
            (side == "LONG" and ms.get("structure") == "BULLISH")
            or (side == "SHORT" and ms.get("structure") == "BEARISH")
        )
        relaxed_cont_symbol = _smc_symbol_base(symbol) in SMC_VOL_CONT_RELAXED_SYMBOLS
        strong_continuation = (
            smc_score >= SMC_WEAK_CONF_STRONG_SCORE
            and rvol >= SMC_VOL_CONT_RVOL_MIN
            and bos_aligned
            and (SMC_VOL_CONT_ALLOW_SIDEWAYS or _base.current_regime != "SIDEWAYS")
            and (
                displacement_aligned
                or structure_aligned
                or relaxed_cont_symbol
            )
        )
        min_confirmations = 1 if strong_continuation else 2
        if confirmations < min_confirmations:
            if _should_log:
                logger.info(
                    "🚫 SMC WEAK_CONF %s %s — нужно %d подтверждения (OB/FVG/Sweep), есть: OB=%s FVG=%s SW=%s score=%d cont=%s bos=%s disp=%s struct=%s relaxed=%s rvol=%.2f",
                    symbol, side, min_confirmations, ob_in_range, fvg_fill, sweep, smc_score, strong_continuation,
                    bos_aligned, displacement_aligned, structure_aligned, relaxed_cont_symbol, rvol,
                )
            _smc_track_filtered_signal(symbol, "weak_conf")
            continue

        if _base.current_regime == "SIDEWAYS" and SMC_SIDEWAYS_REQUIRE_OB_IN_RANGE and not ob_in_range:
            if _should_log:
                logger.info(
                    "🚫 SMC SIDEWAYS_OB_REQUIRED %s %s — нужен OB in range в SIDEWAYS",
                    symbol, side,
                )
            _smc_track_filtered_signal(symbol, "sideways_ob")
            continue

        if side == "LONG" and _base.current_regime == "SIDEWAYS" and SMC_SIDEWAYS_LONG_BLOCK:
            sideways_long_exception = (
                ms.get("bos_long")
                and ms.get("structure") == "BULLISH"
                and smc_score >= SMC_SIDEWAYS_LONG_EXCEPTION_SCORE
                and confirmations >= 2
                and pd_zone.get("discount")
            )
            if not sideways_long_exception:
                if _should_log:
                    logger.info(
                        "🚫 SMC SIDEWAYS_LONG_BLOCK %s score=%d struct=%s confs=%d",
                        symbol, smc_score, ms.get("structure", "?"), confirmations,
                    )
                _smc_track_filtered_signal(symbol, "sideways_long")
                continue

        _swing_level = ms.get("last_bos_price") or (ms.get("prev_swing_high") if side == "LONG" else ms.get("prev_swing_low"))
        _risky_retest_setup = (
            _base.current_regime == "SIDEWAYS"
            or ms.get("structure") == "RANGING"
            or ms.get("choch_long")
            or ms.get("choch_short")
            or (side == "LONG" and not pd_zone.get("discount"))
            or (side == "SHORT" and not pd_zone.get("premium"))
        )
        _skip_soft_retest = smc_score >= 80 or (sweep and confirmations >= 2)
        if _risky_retest_setup and not _skip_soft_retest:
            _retest_ok = soft_retest_acceptance(side, arr_h, arr_l, arr_c, float(_swing_level or 0.0), float(d.get("atr") or 0.0))
            if not _retest_ok:
                if _should_log:
                    logger.info(
                        "🚫 SMC RETEST_WAIT %s %s level=%.4f struct=%s regime=%s",
                        symbol, side, float(_swing_level or 0.0), ms.get("structure", "?"), _base.current_regime,
                    )
                _smc_track_filtered_signal(symbol, "retest")
                continue

        # ── Premium/Discount фильтр ─────────────────────────────────────
        # LONG: нужен Discount ИЛИ это continuation BOS (BULLISH struct + BOS_L) ИЛИ score≥80
        # SHORT: нужен Premium ИЛИ это continuation BOS (BEARISH struct + BOS_S) ИЛИ score≥80
        _pd_pct = pd_zone.get("pct", 0.5)
        if side == "LONG":
            continuation_bos = ms.get("bos_long") and ms.get("structure") == "BULLISH"
            bos_high_score   = ms.get("bos_long") and smc_score >= 80
            if not pd_zone.get("discount") and not continuation_bos and not bos_high_score:
                if _should_log:
                    logger.info(
                        "🚫 SMC PD_BLOCK %s LONG — не в Discount зоне (pct=%.2f, нужно <%.2f)",
                        symbol, _pd_pct, SMC_DISC_MAX_PCT,
                    )
                _smc_track_filtered_signal(symbol, "pd")
                continue
        else:  # SHORT
            continuation_bos = ms.get("bos_short") and ms.get("structure") == "BEARISH"
            bos_high_score   = ms.get("bos_short") and smc_score >= 80
            if not pd_zone.get("premium") and not continuation_bos and not bos_high_score:
                if _should_log:
                    logger.info(
                        "🚫 SMC PD_BLOCK %s SHORT — не в Premium зоне (pct=%.2f, нужно >%.2f)",
                        symbol, _pd_pct, SMC_PREM_MIN_PCT,
                    )
                _smc_track_filtered_signal(symbol, "pd")
                continue

        # ── Confidence для риск-менеджера ────────────────────────────────
        # SMC conf: нормализуем score 40-100 → 0.4-0.85
        conf = min(0.85, max(0.4, smc_score / 120.0))
        local_regime = "BULLISH" if side == "LONG" else "BEARISH"

        logger.info(
            "   ↳ ⚡ SMC SIGNAL %s %s conf=%.2f score=%d struct=%s",
            symbol, side, conf, smc_score, ms.get("structure", "?"),
        )
        # ── SMC SL: ставим под/над Order Block (ближе к цене = меньше убыток) ──
        _smc_sl_override = None
        if ob:
            _ob_buf = ob.get("bottom", 0.0) if side == "LONG" else ob.get("top", 0.0)
            if _ob_buf > 0:
                _atr_buffer = max(float(d.get("atr") or 0.0) * SMC_OB_SL_ATR_BUFFER, price * SMC_RETEST_MIN_PCT)
                _sweep_buffer = max(float(d.get("atr") or 0.0) * SMC_SWEEP_SL_ATR_BUFFER, price * SMC_RETEST_MIN_PCT)
                if side == "LONG":
                    _smc_sl_override = _ob_buf - _atr_buffer
                    if sweep_info and sweep_info.get("extreme", 0.0) > 0:
                        _smc_sl_override = min(_smc_sl_override, float(sweep_info["extreme"]) - _sweep_buffer)
                    if _smc_sl_override >= price:  # OB выше цены — не используем
                        _smc_sl_override = None
                else:
                    _smc_sl_override = _ob_buf + _atr_buffer
                    if sweep_info and sweep_info.get("extreme", 0.0) > 0:
                        _smc_sl_override = max(_smc_sl_override, float(sweep_info["extreme"]) + _sweep_buffer)
                    if _smc_sl_override <= price:  # OB ниже цены — не используем
                        _smc_sl_override = None
        # ── Claude AI валидация ───────────────────────────────────────────
        if _base._claude is not None:
            try:
                _claude_signal_data = {
                    "side":           side,
                    "smc_score":      smc_score,
                    "market_structure": ms.get("structure", "RANGING"),
                    "bos":            ms.get("bos_long") or ms.get("bos_short"),
                    "choch":          ms.get("choch_long") or ms.get("choch_short"),
                    "displacement":   ms.get("displacement_long") or ms.get("displacement_short"),
                    "ob_in_range":    ob_in_range,
                    "fvg_fill":       fvg_fill,
                    "sweep":          sweep,
                    "discount":       pd_zone.get("discount"),
                    "premium":        pd_zone.get("premium"),
                    "pd_pct":         pd_zone.get("pct", 0.5),
                    "rvol":           round(rvol, 2),
                    "delta":          round(delta, 3),
                    "entry_price":    round(price, 4),
                    "confidence":     round(conf, 3),
                }
                _claude_valid, _claude_reason = await _base._claude.validate_signal(symbol, _claude_signal_data)
                if not _claude_valid:
                    logger.info("🤖 CLAUDE_REJECT %s %s — %s", symbol, side, _claude_reason)
                    continue
                logger.info("🤖 CLAUDE_ACCEPT %s %s — %s", symbol, side, _claude_reason)
            except Exception as _ce:
                logger.debug("Claude SMC validation error %s: %s", symbol, _ce)

        # ── Открываем сделку ─────────────────────────────────────────────
        _attempt_key = f"{symbol}:{side}"
        _now = time.time()
        if _now - _smc_last_attempt.get(_attempt_key, 0) < SMC_SIGNAL_COOLDOWN:
            continue  # уже пытались открыть эту позицию — ждём cooldown
        _smc_last_attempt[_attempt_key] = _now

        _smc_reset_filter_streak(symbol)

        if _smc_sl_override:
            _smc_sl_overrides[symbol] = _smc_sl_override
        await _base.open_trade(
            symbol=symbol,
            side=side,
            base_conf=conf,
            regime_mult=1.0,
            entry_score=smc_score,
            _local_regime=local_regime,
            _adaptive_threshold=symbol_threshold,
        )


# ═══════════════════════════════════════════════════════════════════════════
#  ПАТЧИМ scan_signals в базовом модуле чтобы event loop вызывал нашу версию
# ═══════════════════════════════════════════════════════════════════════════
_base.scan_signals = scan_signals

_orig_record_realized_trade = _base.record_realized_trade

async def _smc_record_realized_trade(symbol: str, pos: dict, exit_price: float, amount: float,
                                     pnl: float, exit_reason: str,
                                     hold_minutes: float | None = None):
    result = await _orig_record_realized_trade(symbol, pos, exit_price, amount, pnl, exit_reason, hold_minutes)
    if symbol in _base.SYMBOLS:
        if pnl < 0:
            streak = _smc_loss_streaks.get(symbol, 0) + 1
            _smc_loss_streaks[symbol] = streak
            if streak >= SMC_MAX_CONSEC_LOSSES:
                until = time.time() + SMC_SYMBOL_LOSS_COOLDOWN_SEC
                _smc_loss_block_until[symbol] = until
                _base.cooldown_map[symbol] = max(_base.cooldown_map.get(symbol, 0), until)
                logger.warning(
                    "🚫 SMC LOSS_STREAK_BLOCK %s streak=%d cooldown=%ds exit=%s pnl=%.2f",
                    symbol, streak, SMC_SYMBOL_LOSS_COOLDOWN_SEC, exit_reason, pnl,
                )
        else:
            if _smc_loss_streaks.get(symbol, 0) > 0:
                logger.info("✅ SMC LOSS_STREAK_RESET %s streak=%d pnl=%.2f", symbol, _smc_loss_streaks[symbol], pnl)
            _smc_loss_streaks[symbol] = 0
            _smc_loss_block_until.pop(symbol, None)
            _smc_reset_filter_streak(symbol)
    return result

_base.record_realized_trade = _smc_record_realized_trade

# ═══════════════════════════════════════════════════════════════════════════
#  SMC SL OVERRIDE — патчим _ot_compute_sizing чтобы применять OB-based SL
# ═══════════════════════════════════════════════════════════════════════════
_smc_sl_overrides: Dict[str, float] = {}

_orig_ot_compute_sizing = _base._ot_compute_sizing

def _smc_ot_compute_sizing(symbol, side, data, final_conf, regime_mult, _local_regime):
    sizing = _orig_ot_compute_sizing(symbol, side, data, final_conf, regime_mult, _local_regime)
    if sizing is not None and symbol in _smc_sl_overrides:
        ob_sl = _smc_sl_overrides.pop(symbol)
        if ob_sl and ob_sl > 0:
            price = sizing["price"]
            lev = float(sizing.get("lev") or _base.risk_manager.leverage(data) or 1.0)

            def _apply_amount_cap(sl_dist: float) -> bool:
                if sl_dist <= 0 or SMC_MAX_RISK_USD <= 0:
                    return True
                raw_amount = min(SMC_MAX_RISK_USD / sl_dist, (_base.TRADE_USD_MAX * lev / price))
                try:
                    new_amount = float(_base.exchange.amount_to_precision(symbol, raw_amount))
                except Exception:
                    new_amount = round(raw_amount, 6)
                try:
                    market = _base.exchange.markets.get(symbol) or {}
                    limits = market.get("limits") or {}
                    min_qty = float((limits.get("amount") or {}).get("min") or 0.0)
                    min_notional = float((limits.get("cost") or {}).get("min") or 0.0)
                    if (min_qty > 0 and new_amount < min_qty) or (min_notional > 0 and new_amount * price < min_notional):
                        return False
                except Exception:
                    pass
                sizing["amount"] = new_amount
                sizing["usd"] = new_amount * price / max(lev, 1e-9)
                return True

            # Применяем OB SL только если он разумный (не дальше 5% от цены)
            min_sl_pct = float(os.getenv("MIN_SL_PCT", "0.005"))
            min_sl_dist = price * min_sl_pct
            if side == "LONG" and ob_sl < price and (price - ob_sl) / price < 0.05:
                sl_dist = abs(price - ob_sl)
                if sl_dist < min_sl_dist:
                    ob_sl = price - min_sl_dist
                    sl_dist = min_sl_dist
                old_sl = sizing["sl"]
                sizing["sl"] = ob_sl
                if not _apply_amount_cap(sl_dist):
                    return None
                # Пересчитываем TP пропорционально чтобы R:R оставался ≥2.0
                tp_dist = abs(sizing["tp"] - price)
                if sl_dist > 0 and tp_dist / sl_dist < 2.0:
                    sizing["tp"] = price + sl_dist * 2.5
                    try:
                        sizing["tp"] = float(_base.exchange.price_to_precision(symbol, sizing["tp"]))
                    except Exception:
                        sizing["tp"] = round(sizing["tp"], 6)
                logger.info("🎯 SMC OB-SL applied %s LONG: %.4f → %.4f (adjusted to floor) amount=%.6f risk<=%.2f$", symbol, old_sl, ob_sl, sizing.get("amount", 0.0), SMC_MAX_RISK_USD)
            elif side == "SHORT" and ob_sl > price and (ob_sl - price) / price < 0.05:
                sl_dist = abs(ob_sl - price)
                if sl_dist < min_sl_dist:
                    ob_sl = price + min_sl_dist
                    sl_dist = min_sl_dist
                old_sl = sizing["sl"]
                sizing["sl"] = ob_sl
                if not _apply_amount_cap(sl_dist):
                    return None
                tp_dist = abs(price - sizing["tp"])
                if sl_dist > 0 and tp_dist / sl_dist < 2.0:
                    sizing["tp"] = price - sl_dist * 2.5
                    try:
                        sizing["tp"] = float(_base.exchange.price_to_precision(symbol, sizing["tp"]))
                    except Exception:
                        sizing["tp"] = round(sizing["tp"], 6)
                logger.info("🎯 SMC OB-SL applied %s SHORT: %.4f → %.4f (adjusted to floor) amount=%.6f risk<=%.2f$", symbol, old_sl, ob_sl, sizing.get("amount", 0.0), SMC_MAX_RISK_USD)
    return sizing

_base._ot_compute_sizing = _smc_ot_compute_sizing

# ═══════════════════════════════════════════════════════════════════════════
#  ТОЧКА ВХОДА — делегируем в main() базового модуля
# ═══════════════════════════════════════════════════════════════════════════
if __name__ == "__main__":
    import asyncio as _asyncio
    print(f"[SMC Bot] Запуск SMC-версии поверх trading_bot_v8_3")
    print(f"[SMC Bot] Стратегия: BOS/ChoCh + Order Blocks + FVG + Liquidity Sweep + P/D Zones")
    print(f"[SMC Bot] Claude AI валидация: {'ВКЛЮЧЕНА' if os.getenv('ANTHROPIC_API_KEY') else 'ВЫКЛЮЧЕНА (нет ключа)'}")
    _asyncio.run(_base.main())
