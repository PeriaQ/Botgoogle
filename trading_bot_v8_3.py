#!/usr/bin/env python3
"""
AI Crypto PRO Trading Bot v8.3 — QUANT SCORING + LOCAL REGIME
======================================================
FIX-SIDE : open_trade — "buy"/"sell" вместо "long"/"short" (код -1117)
FIX-31   : OHLCV дедупликация через dict по timestamp
FIX-32   : валидация индикаторов — обнаружение плоских/битых данных
FIX-33   : TRAINING_MODE — OB/POC/Walls/LiqZone/OI блокировки отключены
FIX-34   : сигнал только по RSI, RSI_LONG=48 RSI_SHORT=52 THRESHOLD=0.20
FIX-35   : минимальный confidence 0.40 в training
FIX-36   : HTF фильтр пропускает если cnt<52 или RSI==0/100
FIX-37   : DeltaFilter — только boost в training, никогда не блокирует
FIX-38   : AggressionFilter — только boost в training
FIX-39   : COOLDOWN=60s в training
FIX-40   : verbose TRADE_RESULT + CANDLE_COUNTS логирование
FIX-41   : htf_confirms_short — убрано условие rsi>40, теперь rsi<60 + macd<0
FIX-42   : trend_short — шорты по тренду при BEARISH/STRONG_BEARISH режиме
FIX-43   : _indicator_regime() — fallback если Ollama говорит SIDEWAYS при явном тренде
FIX-44   : WINRATE FIX (анализ 201 сделки из датасета):
           - HYPE отключён (WR=6.2% на 16 сделках)
           - RvolFilter: блокировка при rvol<0.5 (WIN avg=1.88, LOSS avg=1.21)
           - R:R исправлен: SIDEWAYS TP 2.5→3.5, BULLISH/BEARISH TP 4.0→4.5
           - SHORT заблокирован при BULLISH/STRONG_BULLISH (WR<20%)
           - confidence: RSI экстремальный получает сниженный вес
           - ob_imbalance буст добавлен в confidence
FIX-45   : reconcile_positions() при старте — удаляет «призраков» из стейта
FIX-46   : BTC добавлен в торговлю — $50 позиция, леверидж 5x
FIX-47   : LONG/SHORT quality filter на tick_delta (главный предиктор)
FIX-48   : trend_long — LONG по тренду при BULLISH/STRONG_BULLISH
FIX-49   : drawdown_ok — в TRAINING_MODE не блокирует; SHORT macd>0 жёсткий блок
FIX-50   : _insert_candles O(1) — список вместо dict
FIX-51   : register_pnl async + pnl_lock — устранён race condition
FIX-52   : cancel_all_orders в close_position — очистка осиротевших SL/TP
IMPROVE-1: compute_entry_score() — квантовый AI скоринг входа:
           RSI: +25(70-78), +10(65-70), -20(>82)
           Delta: +25(0.35-0.75), -15(>0.85)
           RVOL: +20(>1.2), -10(<0.8)
           Aggression: +15(0.55-0.85), -10(>0.95)
           HTF RSI: +15(>65 для LONG, <35 для SHORT)
IMPROVE-2: detect_local_regime() — быстрый синхронный детектор режима:
           STRONG_TREND | CHOP | NORMAL
IMPROVE-3: adaptive threshold — STRONG_TREND=10, NORMAL=20, CHOP=35
IMPROVE-4: adaptive position size — CHOP×0.6, TREND×1.0
IMPROVE-5: FOMO block — RSI>82 AND delta>0.85 → skip LONG
IMPROVE-6: try/except вокруг всех критических секций scan_signals
"""

import sys
import os
import asyncio
import time
import json
import math
import random
import signal
import logging
import collections
import traceback
from dataclasses import dataclass
from datetime import datetime, date, timezone
from typing import Callable, Optional, List, Dict, Tuple
from abc import ABC, abstractmethod

# ==================== SAFE IMPORTS ====================
_MISSING = []
try:
    import aiohttp
except ImportError:
    aiohttp = None
    _MISSING.append("aiohttp")
try:
    import aiofiles
except ImportError:
    aiofiles = None
    _MISSING.append("aiofiles")
try:
    import numpy as np
except ImportError:
    np = None
    _MISSING.append("numpy")
try:
    import talib
except ImportError:
    talib = None
    _MISSING.append("TA-Lib")
try:
    from numba import njit as _njit
    _HAS_NUMBA = True
except ImportError:
    _HAS_NUMBA = False
try:
    import ccxt.pro as ccxt
    import ccxt as ccxt_sync
except ImportError:
    ccxt = ccxt_sync = None
    _MISSING.append("ccxt")
try:
    from dotenv import load_dotenv
except ImportError:
    load_dotenv = None
    _MISSING.append("python-dotenv")
try:
    from telegram import Bot as TelegramBot
except ImportError:
    TelegramBot = None
    _MISSING.append("python-telegram-bot")
try:
    import sys as _sys
    import os as _os
    _sys.path.insert(0, _os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "claude"))
    from claude_integration import ClaudeIntegration as _ClaudeIntegrationClass
    _CLAUDE_MODULE_OK = True
except Exception as _claude_import_err:
    _ClaudeIntegrationClass = None
    _CLAUDE_MODULE_OK = False

import os
log_file = os.path.join(os.path.dirname(__file__), "bot.log")
# Используем только FileHandler — StreamHandler вызывал дублирование логов,
# потому что Start.sh перенаправляет stdout >> bot.log 2>&1,
# а FileHandler тоже пишет напрямую в bot.log.
_log_handlers = [logging.FileHandler(log_file, encoding="utf-8")]
# Добавляем StreamHandler только если запущено интерактивно (stdout — терминал)
import sys
if sys.stdout.isatty():
    _log_handlers.append(logging.StreamHandler())
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s: %(message)s",
    handlers=_log_handlers,
)
logger = logging.getLogger("bot")


def _check_deps():
    critical = [d for d in _MISSING if "numba" not in d.lower()]
    if critical:
        logger.error("=" * 55)
        logger.error("❌ MISSING DEPENDENCIES:")
        for d in critical:
            logger.error("   • %s", d)
        logger.error(
            "pip install aiohttp aiofiles numpy python-dotenv "
            "python-telegram-bot ccxt"
        )
        logger.error(
            "TA-Lib: sudo apt install libta-lib-dev && pip install TA-Lib"
        )
        logger.error("=" * 55)
        sys.exit(1)
    if not _HAS_NUMBA:
        logger.warning("⚠️  numba not installed — running without JIT")


_check_deps()

_background_tasks: set = set()
_ff_semaphore: asyncio.Semaphore  # initialised after event loop starts

def _ff_semaphore_init():
    """Call once from async context to initialise the fire_and_forget semaphore."""
    global _ff_semaphore
    _ff_semaphore = asyncio.Semaphore(64)

async def _ff_wrapper(coro, sem: asyncio.Semaphore):
    async with sem:
        try:
            await coro
        except Exception as e:
            logger.warning("fire_and_forget task error: %s\n%s", e, traceback.format_exc())

def fire_and_forget(coro):
    """Schedule a background coroutine bounded by a semaphore.
    Never drop tasks: some callers move protective SL orders."""
    sem = globals().get("_ff_semaphore")
    if sem is None:
        # Event loop not yet running — just create an unbounded task (startup only)
        task = asyncio.create_task(coro)
    else:
        task = asyncio.create_task(_ff_wrapper(coro, sem))
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)
    return task

if load_dotenv:
    load_dotenv(override=True)

# ==================== CONFIG ====================
API_KEY          = os.getenv("API_KEY", "")
API_SECRET       = os.getenv("API_SECRET", "")
TELEGRAM_TOKEN   = os.getenv("TELEGRAM_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
CRYPTOPANIC_KEY  = ""  # deprecated — replaced by AlternativeME (free, no key needed)
GEMINI_API_KEY   = os.getenv("GEMINI_API_KEY", "")
GEMINI_ENABLED   = os.getenv("GEMINI_ENABLED", "true").lower() in ("1", "true", "yes")  # toggle without losing key
if not GEMINI_ENABLED:
    GEMINI_API_KEY = ""  # disabling clears runtime key so all checks "if not GEMINI_API_KEY" work
GEMINI_MODEL     = os.getenv("GEMINI_MODEL", "gemini-2.0-flash")
GEMINI_URL       = "https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent?key={key}"
ANTHROPIC_API_KEY = os.getenv("ANTHROPIC_API_KEY", "")
USE_TESTNET      = os.getenv("USE_TESTNET", "false").lower() == "true"       
LEVERAGE         = int(os.getenv("LEVERAGE", "5"))
TRADE_USD_BASE   = float(os.getenv("TRADE_USD_BASE", "1"))
DAILY_LOSS_LIMIT = float(os.getenv("DAILY_LOSS_LIMIT", "20"))
TRAINING_MODE    = os.getenv("TRAINING_MODE", "false").lower() == "true"
MIRROR_MODE      = os.getenv("MIRROR_MODE", "false").lower() == "true"
PRODUCTION_GUARD_ENABLED = os.getenv("PRODUCTION_GUARD_ENABLED", "true").lower() in ("1", "true", "yes")
PROD_MAX_LEVERAGE = int(os.getenv("PROD_MAX_LEVERAGE", "5"))
PROD_MAX_POSITION_NOTIONAL_USD = float(os.getenv("PROD_MAX_POSITION_NOTIONAL_USD", "75"))
PROD_MAX_TOTAL_NOTIONAL_USD = float(os.getenv("PROD_MAX_TOTAL_NOTIONAL_USD", "300"))
PROD_MAX_WORST_CASE_LOSS_USD = float(os.getenv("PROD_MAX_WORST_CASE_LOSS_USD", os.getenv("DAILY_LOSS_LIMIT", "20")))
PROD_MAX_TRADE_LOSS_USD = float(os.getenv("PROD_MAX_TRADE_LOSS_USD", "0"))
PROD_MAX_OPEN_POSITIONS = int(os.getenv("PROD_MAX_OPEN_POSITIONS", "8"))
PROD_REQUIRE_FRESH_AUDIT = os.getenv("PROD_REQUIRE_FRESH_AUDIT", "true").lower() in ("1", "true", "yes")
PROD_AUDIT_FILE = os.getenv("PROD_AUDIT_FILE", "amr_state_audit.jsonl")
PROD_AUDIT_MAX_AGE_SEC = float(os.getenv("PROD_AUDIT_MAX_AGE_SEC", "180"))
PROD_REQUIRE_FRESH_ENTRY_MARK = os.getenv("PROD_REQUIRE_FRESH_ENTRY_MARK", os.getenv("AMR_REQUIRE_FRESH_MARKPRICE_FOR_ENTRY", "true")).lower() in ("1", "true", "yes")
PROD_ENTRY_MARK_MAX_AGE_SEC = float(os.getenv("PROD_ENTRY_MARK_MAX_AGE_SEC", os.getenv("AMR_ENTRY_MARK_MAX_AGE_SEC", "5")))
PROD_ENTRY_EXEC_GUARD_ENABLED = os.getenv("PROD_ENTRY_EXEC_GUARD_ENABLED", "true").lower() in ("1", "true", "yes")
PROD_MAX_ENTRY_SPREAD_PCT = float(os.getenv("PROD_MAX_ENTRY_SPREAD_PCT", os.getenv("AMR_DYNAMIC_MAX_SPREAD_PCT", "0.08")))
PROD_MAX_ENTRY_DRIFT_PCT = float(os.getenv("PROD_MAX_ENTRY_DRIFT_PCT", "0.30"))
FEE_FALLBACK_ENTRY_RATE = float(os.getenv("FEE_FALLBACK_ENTRY_RATE", "0.0005"))
FEE_FALLBACK_EXIT_RATE = float(os.getenv("FEE_FALLBACK_EXIT_RATE", "0.0005"))
EXCHANGE_FLAT_EXEC_RETRIES = int(os.getenv("EXCHANGE_FLAT_EXEC_RETRIES", "3"))
EXCHANGE_FLAT_EXEC_RETRY_DELAY = float(os.getenv("EXCHANGE_FLAT_EXEC_RETRY_DELAY", "0.35"))
TRAILING_FORCE_REST_ON_UPDATE = os.getenv("TRAILING_FORCE_REST_ON_UPDATE", "true").lower() in ("1", "true", "yes")
PROD_ENTRY_TICK_MAX_AGE_SEC = float(os.getenv("PROD_ENTRY_TICK_MAX_AGE_SEC", str(PROD_ENTRY_MARK_MAX_AGE_SEC)))
PROD_ENTRY_ORDERBOOK_REST_FALLBACK = os.getenv("PROD_ENTRY_ORDERBOOK_REST_FALLBACK", "true").lower() in ("1", "true", "yes")
BASE_ORDERBOOK_WS_ENABLED = os.getenv("BASE_ORDERBOOK_WS_ENABLED", "false").lower() in ("1", "true", "yes")

# Prefix all log messages with [TRAIN] when TRAINING_MODE is active
# so training runs are visually distinct in bot.log
if TRAINING_MODE:
    class _TrainLogFilter(logging.Filter):
        def filter(self, record):
            if not str(record.msg).startswith("[TRAIN]"):
                record.msg = "[TRAIN] " + str(record.msg)
            return True
    logger.addFilter(_TrainLogFilter())

# FIX-34
RSI_LONG         = int(os.getenv("RSI_LONG",  "48"))
RSI_SHORT        = int(os.getenv("RSI_SHORT", "52"))
SIGNAL_THRESHOLD = float(os.getenv("SIGNAL_THRESHOLD", "0.45"))
RULE_BASE_SCORE_MIN = int(os.getenv("RULE_BASE_SCORE_MIN", "35"))
RULE_BASE_SCORE_GAP = int(os.getenv("RULE_BASE_SCORE_GAP", "8"))
HYBRID_SCORING_ENABLED = os.getenv("HYBRID_SCORING_ENABLED", "true").lower() in ("1", "true", "yes")
HYBRID_RULE_WEIGHT = float(os.getenv("HYBRID_RULE_WEIGHT", "0.90"))  # ML слабый (AUC 0.54), rule-based решает
HYBRID_THRESHOLD_SIDEWAYS = float(os.getenv("HYBRID_THRESHOLD_SIDEWAYS", "0.48"))
HYBRID_THRESHOLD_TREND = float(os.getenv("HYBRID_THRESHOLD_TREND", "0.48"))
RUST_EXEC_SHADOW_ENABLED = os.getenv("RUST_EXEC_SHADOW_ENABLED", "false").lower() in ("1", "true", "yes")
RUST_EXEC_SHADOW_ADDR = os.getenv("RUST_EXEC_SHADOW_ADDR", "127.0.0.1:50051")
RUST_EXEC_SHADOW_TIMEOUT_SEC = float(os.getenv("RUST_EXEC_SHADOW_TIMEOUT_SEC", "2.0"))  # FIX: raised 0.4->2.0s (too tight for AWS->Binance RTT)
RUST_EXEC_SHADOW_SAMPLE_RATE = float(os.getenv("RUST_EXEC_SHADOW_SAMPLE_RATE", "1.0"))
# Adaptive conf thresholds per AI regime: SIDEWAYS max achievable conf ≈ 0.33,
# BULLISH/BEARISH get +0.12 boost → threshold can remain 0.45.
SIGNAL_THRESHOLD_SIDEWAYS  = float(os.getenv("SIGNAL_THRESHOLD_SIDEWAYS", "0.45"))
SIGNAL_THRESHOLD_TREND     = float(os.getenv("SIGNAL_THRESHOLD_TREND",   "0.45"))
SHORT_CONF_BONUS_SIDEWAYS  = float(os.getenv("SHORT_CONF_BONUS_SIDEWAYS", "0.04"))
SHORT_CONF_BONUS_TREND     = float(os.getenv("SHORT_CONF_BONUS_TREND", "0.05"))
SHORT_SCORE_BONUS          = int(os.getenv("SHORT_SCORE_BONUS", "2"))
# FIX-39
COOLDOWN_SECONDS = int(os.getenv("COOLDOWN_SECONDS", "300"))  # same in training and production
# Minimum cooldown after a LOSS — prevents rapid retry spiral in low-cooldown (training) mode
MIN_LOSS_COOLDOWN = max(COOLDOWN_SECONDS, int(os.getenv("MIN_LOSS_COOLDOWN", "300")))

# FIX-60: Symbol blacklist — убыточные символы по анализу 436 сделок
_raw_blacklist = os.getenv("SYMBOL_BLACKLIST", "IOTA,ARB,ENA,XLM,KAVA,TRX")
SYMBOL_BLACKLIST: set = {s.strip().upper() for s in _raw_blacklist.split(",") if s.strip()}

# FIX-60: Symbol whitelist — прибыльные символы, буст размера позиции
_raw_whitelist = os.getenv("SYMBOL_WHITELIST", "DYDX,APT,SUI,CHZ,DOT,AVAX,TAO")
SYMBOL_WHITELIST: set = {s.strip().upper() for s in _raw_whitelist.split(",") if s.strip()}
WHITELIST_SIZE_BOOST = float(os.getenv("WHITELIST_SIZE_BOOST", "0.15"))  # +15% size

# FIX-60: Blocked hours UTC — убыточные часы из анализа логов
_raw_blocked_hours = os.getenv("BLOCKED_HOURS_UTC", "2,5,9,22")
BLOCKED_HOURS_UTC: set = {int(h.strip()) for h in _raw_blocked_hours.split(",") if h.strip()}

# FIX-60: SHORT bias — снижение порога при RSI 50-70 (лучший edge по данным)
SHORT_RSI_BIAS_THRESHOLD_MULT = float(os.getenv("SHORT_RSI_BIAS_THRESHOLD_MULT", "0.85"))  # порог ×0.85

# FIX-60: LONG RSI minimum — не ловим падающий нож
LONG_RSI_MIN = int(os.getenv("LONG_RSI_MIN", "40"))  # блок LONG при RSI < 40

# FIX-60: SIDEWAYS strict filter
SIDEWAYS_MIN_ML_CONF = float(os.getenv("SIDEWAYS_MIN_ML_CONF", "0.35"))
SIDEWAYS_RVOL_MIN = float(os.getenv("SIDEWAYS_RVOL_MIN", "0.5"))
SIDEWAYS_RVOL_MAX = float(os.getenv("SIDEWAYS_RVOL_MAX", "3.0"))

# FIX-60: Position sizing by side
LONG_SIZE_MULT  = float(os.getenv("LONG_SIZE_MULT", "0.75"))   # −25% на LONG
SHORT_SIZE_MULT = float(os.getenv("SHORT_SIZE_MULT", "1.25"))  # +25% на SHORT

# ==================== TOP-20 SYMBOLS ====================
# Топ-20 по объёму на Binance USDM Futures
DEFAULT_SYMBOLS = [
    "BTC/USDT:USDT",
    "ETH/USDT:USDT",
    "BNB/USDT:USDT",
    "XRP/USDT:USDT",
    "SOL/USDT:USDT",
    "AAVE/USDT:USDT",
    # --- остальные временно отключены ---
    # "DOGE/USDT:USDT",
    # "ADA/USDT:USDT",
    # "1000PEPE/USDT:USDT",
    # "AVAX/USDT:USDT",
    # "LINK/USDT:USDT",
    # "DOT/USDT:USDT",
    # "TAO/USDT:USDT",
    # "SUI/USDT:USDT",
    # "WIF/USDT:USDT",
    # "NEAR/USDT:USDT",
    # "APT/USDT:USDT",
    # "OP/USDT:USDT",
    # "INJ/USDT:USDT",
    # "ATOM/USDT:USDT",
    # "KAVA/USDT:USDT",
    # "TRB/USDT:USDT",
    # "CHZ/USDT:USDT",
    # "DYDX/USDT:USDT",
    # "JUP/USDT:USDT",
    # "RONIN/USDT:USDT",
    # "CAKE/USDT:USDT",
    # "IOTA/USDT:USDT",
    # "ZEN/USDT:USDT",
    # "DASH/USDT:USDT",
]


BOT_VERSION = "v8.40"
BOT_LABEL   = f"Bot {BOT_VERSION} SCORE-FIX BEARISH-BLOCK"
CORE_REFERENCE_SYMBOLS = ["ETH/USDT:USDT", "BTC/USDT:USDT"]


def _normalize_trade_symbol(symbol: str) -> str:
    """Normalise various symbol formats to ccxt USDT-M futures format.
    BTCUSDT → BTC/USDT:USDT
    BTC/USDT → BTC/USDT:USDT
    BTC/USDT:USDT → BTC/USDT:USDT (already correct)
    """
    s = symbol.strip()
    if not s:
        return s
    if "/" in s and ":" in s:
        return s
    if "/" in s and ":" not in s:
        return s + ":USDT"
    if s.endswith("USDT") and "/" not in s:
        base = s[:-4]
        return f"{base}/USDT:USDT"
    return s


def _dedupe_symbols(symbols: list) -> list:
    """Deduplicate while preserving order."""
    seen: set = set()
    out = []
    for sym in symbols:
        if sym not in seen:
            seen.add(sym)
            out.append(sym)
    return out


def _parse_trade_symbols_env(raw: str) -> list:
    symbols = [_normalize_trade_symbol(s) for s in raw.split(",") if s.strip()]
    return _dedupe_symbols([s for s in symbols if s])


SYMBOLS = _parse_trade_symbols_env(os.getenv("TRADE_SYMBOLS", "")) or _dedupe_symbols(DEFAULT_SYMBOLS)

SYMBOL_TO_CURRENCY = {s: s.split("/")[0].replace("1000", "") for s in SYMBOLS}

SYMBOL_TO_BINANCE = {
    "SOL/USDT:USDT":      "SOLUSDT",
    "XRP/USDT:USDT":      "XRPUSDT",
    "DOGE/USDT:USDT":     "DOGEUSDT",
    "BNB/USDT:USDT":      "BNBUSDT",
    "ADA/USDT:USDT":      "ADAUSDT",
    "1000PEPE/USDT:USDT": "1000PEPEUSDT",
    "AVAX/USDT:USDT":     "AVAXUSDT",
    "LINK/USDT:USDT":     "LINKUSDT",
    "DOT/USDT:USDT":      "DOTUSDT",
    "TAO/USDT:USDT":      "TAOUSDT",
    "HYPE/USDT:USDT":     "HYPEUSDT",
    "TRX/USDT:USDT":      "TRXUSDT",
    "SUI/USDT:USDT":      "SUIUSDT",
    "WIF/USDT:USDT":      "WIFUSDT",
    "NEAR/USDT:USDT":     "NEARUSDT",
    "APT/USDT:USDT":      "APTUSDT",
    "OP/USDT:USDT":       "OPUSDT",
    "ARB/USDT:USDT":      "ARBUSDT",
    "INJ/USDT:USDT":      "INJUSDT",
    "BTC/USDT:USDT":      "BTCUSDT",
    "ETH/USDT:USDT":      "ETHUSDT",
    "MON/USDT:USDT":      "MONUSDT",
    "XLM/USDT:USDT":      "XLMUSDT",
    "UNI/USDT:USDT":      "UNIUSDT",
    "ENA/USDT:USDT":      "ENAUSDT",
    "ONDO/USDT:USDT":     "ONDOUSDT",
    "ASTER/USDT:USDT":    "ASTERUSDT",
    "SEI/USDT:USDT":      "SEIUSDT",
    "1000SHIB/USDT:USDT": "1000SHIBUSDT",
    "CAKE/USDT:USDT":      "CAKEUSDT",
    "IOTA/USDT:USDT":      "IOTAUSDT",
    "ZEN/USDT:USDT":       "ZENUSDT",
    "DASH/USDT:USDT":      "DASHUSDT",
    "ZEC/USDT:USDT":       "ZECUSDT",
    # DEFAULT_SYMBOLS completions
    "ATOM/USDT:USDT":      "ATOMUSDT",
    "KAVA/USDT:USDT":      "KAVAUSDT",
    "DYDX/USDT:USDT":      "DYDXUSDT",
    "JUP/USDT:USDT":       "JUPUSDT",
    "TRB/USDT:USDT":       "TRBUSDT",
    "CHZ/USDT:USDT":       "CHZUSDT",
    "RONIN/USDT:USDT":     "RONINUSDT",
    "AAVE/USDT:USDT":      "AAVEUSDT",
}
BINANCE_TO_SYMBOL = {v: k for k, v in SYMBOL_TO_BINANCE.items()}

# Группы корреляции — не открывать одновременно
# BTC не входит в группы — он лидер рынка, торгуется независимо

# Корреляционные группы обновлены под новые пары
CORRELATION_GROUPS = [
    ["SOL/USDT:USDT",  "AVAX/USDT:USDT", "NEAR/USDT:USDT", "APT/USDT:USDT", "JUP/USDT:USDT"],  # Solana ecosystem
    ["XRP/USDT:USDT",  "ADA/USDT:USDT",  "DOT/USDT:USDT",  "ATOM/USDT:USDT", "KAVA/USDT:USDT"],  # L1 alts
    ["DOGE/USDT:USDT", "WIF/USDT:USDT",  "1000PEPE/USDT:USDT"],  # memes
    ["ARB/USDT:USDT",  "OP/USDT:USDT",   "DYDX/USDT:USDT", "AAVE/USDT:USDT"],  # L2/DeFi perps
    ["LINK/USDT:USDT", "INJ/USDT:USDT"],
    ["RONIN/USDT:USDT", "CHZ/USDT:USDT"],  # gaming/fan tokens
    ["ZEN/USDT:USDT", "DASH/USDT:USDT", "ZEC/USDT:USDT"],   # privacy/payments
    ["BNB/USDT:USDT",  "CAKE/USDT:USDT"],  # BSC ecosystem
    ["SUI/USDT:USDT",  "IOTA/USDT:USDT"],  # newer L1s
    ["TAO/USDT:USDT",  "TRB/USDT:USDT"],  # high-volatility AI/oracle
]


def _validate_symbol_configuration(symbols: list) -> None:
    """Log warnings for symbols missing from SYMBOL_TO_BINANCE or CORRELATION_GROUPS."""
    all_corr = {s for g in CORRELATION_GROUPS for s in g}
    for sym in symbols:
        if sym not in SYMBOL_TO_BINANCE:
            base_part = sym.split("/")[0]
            binance_name = f"{base_part}USDT"
            SYMBOL_TO_BINANCE[sym] = binance_name
            BINANCE_TO_SYMBOL[binance_name] = sym
            logger.info("ℹ️ CONFIG: Auto-mapped new symbol %s -> %s for liquidation streams", sym, binance_name)
        if sym not in CORE_REFERENCE_SYMBOLS and sym not in all_corr:
            logger.info(
                "ℹ️ CONFIG: %s is not in any CORRELATION_GROUPS — correlation filter inactive for it", sym
            )


_validate_symbol_configuration(SYMBOLS)

TIMEFRAME      = "5m"
TIMEFRAME_HTF  = "15m"
TIMEFRAME_MACRO = "1h"
TRADE_USD_MIN  = float(os.getenv("TRADE_USD_MIN", "1.0"))
TRADE_USD_MAX  = float(os.getenv("TRADE_USD_MAX", "50.0"))
AMR_TRADE_USD_MIN = float(os.getenv("AMR_TRADE_USD_MIN", "1.0"))
MAX_OPEN_POSITIONS = 8   # увеличено для 21 пары
MAX_SAME_DIRECTION = 6   # FIX-56: увеличено с 4 до 6 — иначе reconcile LONGs блокируют все новые входы
MAX_POSITION_HOURS = 8
MAX_LOSS_NO_SL_PCT  = 0.02    # FIX-57: 2% max loss for positions without SL/TP (reconciled)
MIN_CANDLES        = 60

# FIX-46: BTC торгуется с увеличенным размером и пониженным плечом
# BTC ликвиднее альтов, ATR% меньше → нужен больший размер для сопоставимого PnL
# Плечо 5x вместо 10x — снижает риск ликвидации при волатильных свингах BTC 
BTC_TRADE_USD = float(os.getenv("BTC_TRADE_USD", "1"))
BTC_LEVERAGE  = int(os.getenv("BTC_LEVERAGE", "5"))

ATR_LENGTH            = 14
ATR_SL_MULT             = float(os.getenv("ATR_SL_MULT", "2.5"))  # primary exchange SL distance
ATR_TP_MULT             = float(os.getenv("ATR_TP_MULT", "3.5"))  # FIX-RR: было 4.6
ATR_BREAKEVEN_TRIGGER   = float(os.getenv("ATR_BREAKEVEN_TRIGGER", "1.25"))
ATR_TRAIL_TRIGGER       = float(os.getenv("ATR_TRAIL_TRIGGER", "1.6"))
ATR_TRAIL_DIST          = float(os.getenv("ATR_TRAIL_DIST", "0.85"))
TRAILING_ADAPTIVE_ATR_ENABLED = os.getenv("TRAILING_ADAPTIVE_ATR_ENABLED", "true").lower() in ("1", "true", "yes")
TRAILING_ATR_ZSCORE_K        = float(os.getenv("TRAILING_ATR_ZSCORE_K", "0.25"))
TRAILING_ATR_ZSCORE_MAX      = float(os.getenv("TRAILING_ATR_ZSCORE_MAX", "3.0"))
TRAILING_ATR_MULT_MAX        = float(os.getenv("TRAILING_ATR_MULT_MAX", "1.8"))
TRAILING_GEAR_LOG_ENABLED    = os.getenv("TRAILING_GEAR_LOG_ENABLED", "true").lower() in ("1", "true", "yes")
TRAILING_GEAR_LOG_MIN_SEC    = float(os.getenv("TRAILING_GEAR_LOG_MIN_SEC", "60"))
TRAILING_GEAR_EXHAUST_VWAP_DIST = float(os.getenv("TRAILING_GEAR_EXHAUST_VWAP_DIST", "0.08"))
TRAILING_GEAR_HTF_RSI_HIGH   = float(os.getenv("TRAILING_GEAR_HTF_RSI_HIGH", "72"))
TRAILING_GEAR_HTF_RSI_LOW    = float(os.getenv("TRAILING_GEAR_HTF_RSI_LOW", "28"))
PARTIAL_CLOSE_TRIGGER   = float(os.getenv("PARTIAL_CLOSE_TRIGGER", "0.05"))
PARTIAL_CLOSE_PCT       = float(os.getenv("PARTIAL_CLOSE_PCT", "0.33"))
PARTIAL_CLOSE_TRIGGER2  = float(os.getenv("PARTIAL_CLOSE_TRIGGER2", "0.09"))
PARTIAL_CLOSE_PCT2      = float(os.getenv("PARTIAL_CLOSE_PCT2", "0.33"))

FUNDING_THRESHOLD     = 0.002
LIQUIDATION_SPIKE_USD = 50_000
LIQUIDATION_TTL       = 120
LIQ_CLUSTER_WINDOW    = 10
LIQ_CLUSTER_USD       = 200_000

OB_BULLISH_THRESHOLD = 1.3
OB_BEARISH_THRESHOLD = 0.7

# FIX-44: RVOL минимальный порог — из анализа датасета (201 сделка)
# rvol>0.5 → WR 40.9% vs 35.8% общий; rvol>0.5 AND ob_imb>0.7 → WR 47%
# FIX-59: повышено до 1.2; снижено до 0.25 для накопления датасета
RVOL_MIN_THRESHOLD = float(os.getenv("RVOL_MIN", "0.25"))
MIN_RR_RATIO = float(os.getenv("MIN_RR_RATIO", "1.5"))  # Minimum reward:risk ratio for entry
MIN_RR_TOLERANCE = float(os.getenv("MIN_RR_TOLERANCE", "0.005"))  # Allow tiny precision drift after exchange rounding
MM_TRAP_HIGH = float(os.getenv("MM_TRAP_HIGH", "10.0" if TRAINING_MODE else "5.0"))
MM_TRAP_LOW  = float(os.getenv("MM_TRAP_LOW", "0.10" if TRAINING_MODE else "0.2"))

OI_DELTA_THRESHOLD = 0.005
VP_BINS            = 60
VP_LOOKBACK        = 100
VP_POC_BUFFER      = 0.003

STOP_HUNT_SWEEP_PCT   = 0.002
STOP_HUNT_RECOVER_PCT = 0.0005
STOP_HUNT_CONFIDENCE  = 0.18
WALL_MULTIPLIER       = 3.5
WALL_BLOCK_DIST       = 0.006
MS_SWING_LOOKBACK     = 5
MS_SWING_HISTORY      = 6
MS_STRUCTURE_BOOST    = 0.12

PLE_ROUND_NUMBER_STEP = 100
PLE_ZONE_BUFFER       = 0.004

AGG_LOOKBACK       = 20
AGG_BULL_THRESHOLD = 0.80 if TRAINING_MODE else 0.65
AGG_BEAR_THRESHOLD = 0.20 if TRAINING_MODE else 0.35
AGG_FILTER_BOOST   = 0.05
SWEEP_CONT_BOOST   = 0.15

DELTA_BULL_BOOST = 0.10
DELTA_BEAR_BOOST = -0.10
_env_delta_block = float(os.getenv("DELTA_BEAR_BLOCK", "0.30 "))  # magnitude; e.g. 0.99 = block only 99%+ imbalance
DELTA_BULL_BLOCK = 0.50 if TRAINING_MODE else  abs(float(os.getenv("DELTA_BULL_BLOCK", "0.30")))
DELTA_BEAR_BLOCK = -0.50 if TRAINING_MODE else -abs(float(os.getenv("DELTA_BEAR_BLOCK", "0.30")))
DELTA_WINDOW_SEC = 60

# Поднято с 0.002 до 0.015, так как на альтах расхождение price и mark_price в 1-1.5% во время движения - это норма.
MARKPRICE_MAX_PREMIUM = 0.015 if TRAINING_MODE else 0.015

DATASET_FILE       = "training_dataset.jsonl"
NEAR_SIGNALS_FILE  = "near_signals.jsonl"    # Отдельный файл для near-сигналов (не попадает в основной датасет)
NEAR_SIGNALS_RATIO = 0.8   # score >= threshold * 0.8 и < threshold
NEAR_RATE_PER_SYMBOL = 600  # не чаще 1 записи на символ каждые N секунд
_near_hourly_count = 0        # счётчик за текущий час
_near_hour_ts      = 0.0      # начало текущего час
NEAR_MAX_PER_HOUR  = 20       # макс near-записей в час всего
_near_last_ts: dict = {}      # symbol+side -> last write timestamp
DATASET_MAX_ROWS   = 50_000
NEWS_CACHE_TTL     = 300
PATTERN_CACHE_TTL  = 60
AI_REGIME_UPDATE_INTERVAL = int(os.getenv("GEMINI_REGIME_INTERVAL", "300"))  # 5 min default, ~288/day
POSITIONS_FILE     = "positions_state.json"
PNL_STATE_FILE     = "pnl_state.json"   # FIX-54: persist daily_pnl across restarts
EQUITY_LOG_FILE    = "equity_curve.jsonl"
MODEL_FILE         = "signal_model.pkl"
ML_MIN_SCORE       = float(os.getenv("ML_MIN_SCORE", "0.55"))
ML_FILTER_ENABLED  = os.getenv("ML_FILTER", "false").lower() in ("1", "true", "yes")  # disabled: ML already in hybrid score
ML_UPDATE_INTERVAL = 30

MAX_DRAWDOWN_PCT     = 0.20
KELLY_FRACTION       = float(os.getenv("KELLY_FRACTION", "0.15"))  # FIX-60: снижено с 0.25 до 0.15 пока WR<55%
HIGH_VOLATILITY_MULT = 1.5
LOW_LEVERAGE         = 5
NO_SL_MAX_HOLD_MINUTES = 240

# Primary exchange SL must follow ATR_SL_MULT from .env.  Regime-specific
# hardcoded values here silently overrode the production risk tune.
REGIME_SL_MULT = {
    "STRONG_BULLISH": ATR_SL_MULT,
    "BULLISH":        ATR_SL_MULT,
    "SIDEWAYS":       ATR_SL_MULT,
    "BEARISH":        ATR_SL_MULT,
    "STRONG_BEARISH": ATR_SL_MULT,
}
# TP: SIDEWAYS увеличен до 4.0 — R:R=2.0 покрывает комиссии и даёт реальный профит
REGIME_TP_MULT = {
    "STRONG_BULLISH": 4.5,   # R:R = 4.5/1.5 = 3.0
    "BULLISH":        4.0,   # R:R = 4.0/1.6 = 2.5 → WR=44% → EV=+0.54 ✅
    "SIDEWAYS":       4.0,   # R:R = 4.0/2.0 = 2.0 → WR=35% → EV=+0.35 ✅
    "BEARISH":        4.0,   # R:R = 4.0/1.6 = 2.5 → WR=89% → EV=+2.1 ✅
    "STRONG_BEARISH": 4.5,   # R:R = 4.5/1.5 = 3.0
}

SCAN_INTERVAL_SEC   = 10
CANDLE_LOG_INTERVAL = 30
MAX_OHLCV_LEN       = 1000

# === IMPROVEMENT: AI Entry Scoring thresholds ===
# Derived from dataset analysis — quantitative signal weights
AI_SCORE_THRESHOLD_NORMAL      = float(os.getenv("AI_SCORE_THRESHOLD", "35"))  # 5→35 (score gate was dead at 5)
AI_SCORE_THRESHOLD_STRONG_TREND = float(os.getenv("AI_SCORE_THRESHOLD_TREND", "30"))  # 5→30
AI_SCORE_THRESHOLD_CHOP        = float(os.getenv("AI_SCORE_THRESHOLD_CHOP", "50"))   # 15→50

# Local regime detection thresholds (separate from AI Ollama regime)
LOCAL_REGIME_STRONG_TREND_RSI  = 70     # RSI > this on both LTF+HTF = STRONG_TREND
LOCAL_REGIME_CHOP_RVOL         = 0.8    # rvol < this = potential chop
LOCAL_REGIME_CHOP_DELTA        = 0.3    # |delta| < this = no directional flow

# Position size multipliers per local regime
CHOP_SIZE_MULT  = 0.6   # reduce size in choppy market
TREND_SIZE_MULT = 1.0   # full size in strong trend

# ==================== TELEGRAM ====================
telegram_bot = (
    TelegramBot(token=TELEGRAM_TOKEN)
    if TelegramBot and TELEGRAM_TOKEN else None
)


async def send_telegram(msg: str):
    logger.info("[TG] %s", msg)
    if telegram_bot and TELEGRAM_CHAT_ID:
        try:
            await telegram_bot.send_message(chat_id=TELEGRAM_CHAT_ID, text=msg)
        except Exception as e:
            logger.error("Telegram: %s", e)


# ==================== EXCHANGE ====================
exchange = ccxt.binanceusdm({
    "apiKey":          API_KEY,
    "secret":          API_SECRET,
    "enableRateLimit": True,
    "sandbox":         USE_TESTNET,  # Use testnet/sandbox API endpoints when USE_TESTNET=True
    "options":         {
        "defaultType": "future",
        "warnOnFetchOpenOrdersWithoutSymbol": False,
    },
})

# ==================== WS ORDER API ====================
_ws_order_api: Optional["BinanceWSOrderAPI"] = None


class BinanceWSOrderAPI:
    """Low-latency WebSocket Order API for Binance USDM Futures.
    Each request is individually HMAC-signed. Auto-reconnects.
    Used by create_order_fast(); REST fallback on any failure.
    """
    _WS_URL         = "wss://ws-fapi.binance.com/ws-fapi/v1"
    _WS_URL_TESTNET = "wss://testnet.binancefuture.com/ws-fapi/v1"

    def __init__(self, api_key: str, secret: str, testnet: bool = False):
        self._api_key        = api_key
        self._secret         = secret.encode()
        self._url            = self._WS_URL_TESTNET if testnet else self._WS_URL
        self._ws:            Optional[aiohttp.ClientWebSocketResponse] = None
        self._session:       Optional[aiohttp.ClientSession] = None
        self._pending:       Dict[str, asyncio.Future] = {}
        self._recv_task:     Optional[asyncio.Task] = None
        self._reconnect_task: Optional[asyncio.Task] = None  # tracked for clean shutdown
        self._id             = 0
        self.available       = False

    def _next_id(self) -> str:
        self._id += 1
        return f"o{self._id}"

    def _sign(self, params: dict) -> str:
        import hmac as _hmac, hashlib
        qs = "&".join(f"{k}={v}" for k, v in sorted(params.items()))
        return _hmac.new(self._secret, qs.encode(), hashlib.sha256).hexdigest()

    async def connect(self):
        tmp_session = None
        try:
            tmp_session = aiohttp.ClientSession()
            self._session = tmp_session
            self._ws = await self._session.ws_connect(
                self._url, heartbeat=20, timeout=aiohttp.ClientTimeout(total=10)
            )
            self._recv_task = asyncio.create_task(self._recv_loop(), name="ws_order_recv")
            self.available = True
            logger.info("⚡ WS Order API connected → %s", self._url)
        except asyncio.CancelledError:
            if tmp_session and not tmp_session.closed:
                try:
                    await tmp_session.close()
                except Exception:
                    pass
            self._session = None
            raise
        except Exception as e:
            logger.warning("⚡ WS Order API connect failed: %s — will retry", e)
            self.available = False
            # Close the just-created session immediately to avoid "Unclosed client session" leak
            if self._session and not self._session.closed:
                try:
                    await self._session.close()
                except Exception:
                    pass
            self._session = None
            self._schedule_reconnect()

    async def _recv_loop(self):
        try:
            async for msg in self._ws:
                if msg.type == aiohttp.WSMsgType.TEXT:
                    try:
                        data   = json.loads(msg.data)
                        req_id = str(data.get("id", ""))
                        fut    = self._pending.pop(req_id, None)
                        if fut and not fut.done():
                            fut.set_result(data)
                    except Exception as e:
                        logger.debug("⚡ WS Order recv parse: %s", e)
                elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                    break
        except Exception as e:
            logger.warning("⚡ WS Order API recv error: %s", e)
        finally:
            self.available = False
            for fut in list(self._pending.values()):
                if not fut.done():
                    fut.set_exception(ConnectionError("WS disconnected"))
            self._pending.clear()
            logger.warning("⚡ WS Order API disconnected — reconnecting")
            self._schedule_reconnect()

    def _schedule_reconnect(self):
        """Start a reconnect task only if one is not already running."""
        if self._reconnect_task and not self._reconnect_task.done():
            return
        self._reconnect_task = asyncio.create_task(self._reconnect(), name="ws_order_reconnect")

    async def _reconnect(self):
        delays = (3, 10, 30, 60)
        attempt = 0
        while True:
            delay = delays[min(attempt, len(delays) - 1)]
            await asyncio.sleep(delay)
            tmp_session = None
            try:
                if self._ws and not self._ws.closed:
                    await self._ws.close()
                if self._session and not self._session.closed:
                    await self._session.close()
                self._session = None
                tmp_session = aiohttp.ClientSession()
                self._session = tmp_session
                self._ws = await self._session.ws_connect(
                    self._url, heartbeat=20, timeout=aiohttp.ClientTimeout(total=10)
                )
                self._recv_task = asyncio.create_task(self._recv_loop(), name="ws_order_recv")
                self.available = True
                logger.info("⚡ WS Order API reconnected → %s", self._url)
                return
            except asyncio.CancelledError:
                # Task is being shut down — close the session we just created and stop
                if tmp_session and not tmp_session.closed:
                    try:
                        await tmp_session.close()
                    except Exception:
                        pass
                self._session = None
                raise
            except Exception as e:
                attempt += 1
                logger.warning(
                    "⚡ WS Order API reconnect attempt %d failed: %s — retrying in background",
                    attempt,
                    e,
                )
                if self._session and not self._session.closed:
                    try:
                        await self._session.close()
                    except Exception:
                        pass
                self._session = None

    async def execute(self, method: str, params: dict) -> dict:
        """Send a signed WS request and await the response."""
        if not self.available or not self._ws or self._ws.closed:
            raise ConnectionError("WS Order API not available")
        params = dict(params)
        params["timestamp"] = int(time.time() * 1000)
        params["apiKey"]    = self._api_key
        params["signature"] = self._sign(params)
        req_id = self._next_id()
        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        self._pending[req_id] = fut
        try:
            await self._ws.send_str(json.dumps({"id": req_id, "method": method, "params": params}))
            result = await asyncio.wait_for(fut, timeout=8.0)
        except asyncio.TimeoutError:
            self._pending.pop(req_id, None)
            raise TimeoutError(f"WS order timeout: {method}")
        if result.get("status") != 200:
            err = result.get("error", {})
            raise Exception(f"WS order error {err.get('code')}: {err.get('msg')}")
        return result.get("result", {})

    async def close(self):
        self.available = False
        if self._reconnect_task and not self._reconnect_task.done():
            self._reconnect_task.cancel()
        if self._recv_task:
            self._recv_task.cancel()
        try:
            if self._ws:
                await self._ws.close()
        except Exception:
            pass
        try:
            if self._session and not self._session.closed:
                await self._session.close()
        except Exception:
            pass


# Per-symbol lock to prevent concurrent _update_exchange_sl_order calls
_sl_update_locks: Dict[str, asyncio.Lock] = collections.defaultdict(asyncio.Lock)
# Per-symbol last SL price sent to exchange — skip if unchanged
_sl_last_sent: Dict[str, float] = {}


# ─── Binance Algo/Conditional Order helpers ───────────────────────────
# SL/TP bracket orders (STOP_MARKET, TAKE_PROFIT_MARKET):
# On LIVE Binance USDM: placed via /fapi/v1/order → appear in fetch_open_orders.
# On DEMO Binance USDM: ccxt routes them to the Algo/Conditional endpoint
# (/fapi/v1/algo/order) → return an algoId, and appear ONLY in
# /fapi/v1/algo/openOrders (fapiPrivateGetOpenAlgoOrders).
# We query BOTH endpoints and normalise to a unified list.

async def _fetch_algo_orders(symbol: str | None = None) -> list:
    """Return open conditional (STOP_MARKET / TAKE_PROFIT_MARKET) orders for symbol.
    Queries both standard /fapi/v1/openOrders AND the algo/conditional endpoint
    (needed on demo where ccxt routes STOP_MARKET to the algo API automatically).
    Normalises each order to {'id', 'type', 'side', 'stopPrice', 'info'}."""
    orders = []

    # ── 1. Standard open orders (/fapi/v1/openOrders) ──
    try:
        for o in (await exchange.fetch_open_orders(symbol) or []):
            raw = o.get("info", {})
            order_type = str(raw.get("type") or o.get("type") or "").upper()
            if order_type not in ("STOP_MARKET", "TAKE_PROFIT_MARKET"):
                continue
            stop_price = float(
                raw.get("stopPrice") or o.get("stopPrice") or
                o.get("triggerPrice") or 0
            )
            orders.append({
                "id":        str(o.get("id") or ""),
                "type":      order_type,
                "side":      str(o.get("side") or "").lower(),
                "stopPrice": stop_price,
                "info":      raw,
            })
    except Exception as e:
        logger.warning("_fetch_algo_orders standard(%s): %s", symbol, e)

    # ── 2. Algo/Conditional orders (/fapi/v1/algo/openOrders) ──
    # On demo-fapi, ccxt automatically routes STOP_MARKET to this endpoint.
    # These orders have algoId (not orderId) and won't appear in fetch_open_orders.
    try:
        params: dict = {}
        binance_sym: str = ""
        if symbol:
            binance_sym = (
                symbol.replace("/", "").replace(":USDT", "")
                      .replace(":BTC", "").replace(":BUSD", "")
            )
            params["symbol"] = binance_sym
        algo_raw = await exchange.fapiPrivateGetOpenAlgoOrders(params)
        if isinstance(algo_raw, list):
            seen_ids = {o["id"] for o in orders}
            for ao in algo_raw:
                order_type = str(ao.get("orderType") or "").upper()
                if order_type not in ("STOP_MARKET", "TAKE_PROFIT_MARKET"):
                    continue
                # Client-side symbol filter: guard against API returning all symbols
                # when a symbol filter is passed (observed on demo-fapi).
                if binance_sym:
                    ao_sym = str(ao.get("symbol") or "").upper()
                    if ao_sym and ao_sym != binance_sym.upper():
                        logger.debug(
                            "_fetch_algo_orders: skipping cross-symbol order %s (wanted %s)",
                            ao_sym, binance_sym,
                        )
                        continue
                algo_id = str(ao.get("algoId") or "")
                if algo_id in seen_ids:
                    continue  # skip if already captured by standard endpoint
                stop_price = float(ao.get("triggerPrice") or ao.get("stopPrice") or 0)
                orders.append({
                    "id":        algo_id,
                    "type":      order_type,
                    "side":      str(ao.get("side") or "").lower(),
                    "stopPrice": stop_price,
                    "info":      {**ao, "type": order_type, "stopPrice": str(stop_price)},
                    "_is_algo":  True,
                })
    except Exception as e:
        logger.debug("_fetch_algo_orders algo(%s): %s", symbol, e)

    return orders


async def _cancel_algo_order(order_or_id, symbol: str | None = None) -> bool:
    if isinstance(order_or_id, dict):
        order_id = order_or_id.get("id")
        is_algo = order_or_id.get("_is_algo", False)
    else:
        order_id = order_or_id
        is_algo = False

    try:
        if is_algo:
            # Try private algo endpoint (only needed for demo accounts/algoId)
            try:
                await exchange.fapiPrivateDeleteAlgoOrder({"algoId": str(order_id)})
                logger.debug("Cancelled algo order %s (%s)", order_id, symbol or "?")
                return True
            except Exception:
                pass
        
        # Live accounts or standard orders: call cancel_order directly
        await exchange.cancel_order(str(order_id), symbol)
        logger.debug("Cancelled standard SL/TP order %s (%s)", order_id, symbol or "?")
        return True
    except Exception as e:
        logger.warning("_cancel_algo_order %s (%s): %s", order_id, symbol, e)
        return False


async def _cancel_all_algo_orders_for_symbol(symbol: str) -> int:
    """Cancel ALL open conditional SL/TP orders for a given symbol. Returns count cancelled."""
    orders = await _fetch_algo_orders(symbol)
    cancelled = 0
    for o in orders:
        if await _cancel_algo_order(o, symbol):
            cancelled += 1
    return cancelled


def _order_symbol_to_ccxt(order: dict) -> str:
    """Best-effort conversion of Binance/ccxt order symbol to ccxt futures format."""
    if not isinstance(order, dict):
        return ""
    raw = order.get("symbol") or order.get("info", {}).get("symbol") or ""
    return _normalize_trade_symbol(str(raw)) if raw else ""


async def _fetch_symbols_with_open_orders() -> set[str]:
    """Return symbols that currently have open standard or conditional orders."""
    symbols: set[str] = set()
    try:
        for o in (await exchange.fetch_open_orders() or []):
            sym = _order_symbol_to_ccxt(o)
            if sym:
                symbols.add(sym)
    except Exception as e:
        logger.debug("OrphanCleanup fetch all standard orders: %s", e)
    try:
        for o in (await _fetch_algo_orders(None) or []):
            sym = _order_symbol_to_ccxt(o)
            if sym:
                symbols.add(sym)
    except Exception as e:
        logger.debug("OrphanCleanup fetch all algo orders: %s", e)
    return symbols


def _algo_order_type(o: dict) -> str:
    """Return normalised type string from a ccxt order dict."""
    return str(o.get("type") or "").upper()


def _algo_trigger_price(o: dict) -> float:
    """Extract trigger/stop price from a ccxt order dict."""
    return float(o.get("stopPrice") or o.get("info", {}).get("stopPrice") or 0)


async def _fetch_algo_sl_tp(symbol: str) -> tuple:
    """Return (sl_orders, tp_orders) lists from algo order API for symbol."""
    orders = await _fetch_algo_orders(symbol)
    sl = [o for o in orders if _algo_order_type(o) in ("STOP_MARKET", "STOP")]
    tp = [o for o in orders if _algo_order_type(o) in ("TAKE_PROFIT_MARKET", "TAKE_PROFIT")]
    return sl, tp


def _schedule_unprotected_emergency_close(symbol: str, reason: str) -> None:
    """Close a live position asynchronously when exchange-side SL protection is absent."""
    close_fn = globals().get("close_position")
    if not callable(close_fn):
        logger.error("Emergency close unavailable for %s (%s): close_position not loaded", symbol, reason)
        return
    try:
        task = asyncio.create_task(close_fn(symbol, reason), name=f"emergency_close_{symbol}")
        _background_tasks.add(task)
        task.add_done_callback(_background_tasks.discard)
    except Exception as exc:
        logger.error("Emergency close scheduling failed for %s (%s): %s", symbol, reason, exc)


async def _update_exchange_sl_order(symbol: str, side: str, amount: float, new_sl: float) -> Optional[float]:
    """Update the exchange-side SL for an open position.
    Strategy: place new STOP_MARKET FIRST, then cancel old duplicates.
    This ensures the position is never left without exchange protection.
    Returns the exchange-accepted stop price; local state is updated only after confirmation.
    Serialized per-symbol to prevent concurrent calls from creating duplicate orders.
    """
    async with _sl_update_locks[symbol]:
        pos_side   = side if POSITION_MODE_HEDGED else "BOTH"
        close_side = "sell" if side == "LONG" else "buy"
        try:
            sl_price = float(exchange.price_to_precision(symbol, new_sl))
        except Exception:
            sl_price = round(new_sl, 6)

        # Skip if the rounded price hasn't changed since last update
        last = _sl_last_sent.get(symbol, 0.0)
        if last > 0 and abs(sl_price - last) < 1e-8:
            return sl_price
        _sl_last_sent[symbol] = sl_price

        new_params = {
            "positionSide": pos_side,
            "workingType":  "MARK_PRICE",
            "stopPrice":    sl_price,
        }
        if not POSITION_MODE_HEDGED:
            new_params["reduceOnly"] = True

        # Step 1: snapshot existing SL orders (we will cancel AFTER placing the new one)
        old_sl_orders: list = []
        try:
            old_sl_orders, _ = await _fetch_algo_sl_tp(symbol)
        except Exception as e:
            logger.debug("_update_exchange_sl_order %s: pre-fetch old SL: %s", symbol, e)

        # Step 2: place NEW STOP_MARKET first — position never left unprotected
        new_order = None
        try:
            new_order    = await exchange.create_order(symbol, "STOP_MARKET", close_side, amount, params=new_params)
            new_order_id = str(new_order.get("id") or "")
            logger.debug("🔄 Exchange SL placed %s → %.4f (algoId=%s)", symbol, sl_price, new_order_id)
        except Exception as e:
            # -2021: stopPrice would immediately trigger — adjust slightly and retry once
            if "-2021" in str(e) or "would trigger" in str(e).lower():
                try:
                    _adj = sl_price * 1.001 if close_side == "buy" else sl_price * 0.999
                    _adj = float(exchange.price_to_precision(symbol, _adj))
                    new_params["stopPrice"] = _adj
                    new_order    = await exchange.create_order(symbol, "STOP_MARKET", close_side, amount, params=new_params)
                    new_order_id = str(new_order.get("id") or "")
                    logger.info("🔄 Exchange SL placed %s → %.4f (adj from %.4f, -2021)", symbol, _adj, sl_price)
                    sl_price = _adj
                except Exception as e2:
                    log_fn = logger.warning if old_sl_orders else logger.error
                    log_fn(
                        "_update_exchange_sl_order %s: SL %.4f rejected after -2021 adj: %s; old SL kept=%s",
                        symbol, sl_price, e2, bool(old_sl_orders),
                    )
                    if not old_sl_orders:
                        _schedule_unprotected_emergency_close(symbol, "sl-update-2021-no-protection")
                    _sl_last_sent.pop(symbol, None)
                    return None
            else:
                log_fn = logger.warning if old_sl_orders else logger.error
                log_fn(
                    "_update_exchange_sl_order %s: failed to place new SL %.4f: %s; old SL kept=%s",
                    symbol, sl_price, e, bool(old_sl_orders),
                )
                if not old_sl_orders:
                    _schedule_unprotected_emergency_close(symbol, "sl-update-failed-no-protection")
                _sl_last_sent.pop(symbol, None)  # allow retry next cycle
                return None
        if new_order is None:
            _sl_last_sent.pop(symbol, None)
            return None

        # Step 3: cancel old SL orders now that new one is active
        for o in old_sl_orders:
            try:
                await _cancel_algo_order(o, symbol)
            except Exception as e:
                logger.debug("_update_exchange_sl_order %s: cancel old SL %s: %s", symbol, o.get("id"), e)
        return sl_price


async def _apply_bracket_orders(symbol: str, entry_side: str, amount: float, entry_params: dict) -> bool:
    """Place SL and TP exchange orders after an entry fill.
    Returns True if all bracket orders were placed successfully, False otherwise.
    """
    # Accept both "buy"/"sell" (from create_order_fast) and "LONG"/"SHORT" (from bracket_health_task)
    close_side  = "sell" if entry_side.lower() in ("buy", "long") else "buy"
    pos_side    = str(entry_params.get("positionSide", "BOTH"))
    reduce_flag = pos_side == "BOTH"
    sl_info  = entry_params.get("stopLoss") or {}
    tp_info  = entry_params.get("takeProfit") or {}
    sl_price = float(sl_info.get("triggerPrice") or sl_info.get("stopPrice") or 0)
    tp_price = float(tp_info.get("triggerPrice") or tp_info.get("stopPrice") or 0)
    base = {"positionSide": pos_side, "workingType": "MARK_PRICE"}
    if reduce_flag:
        base["reduceOnly"] = True
    success = True
    atr_step = abs(sl_price - tp_price) * 0.05 if sl_price and tp_price else 0.0
    for label, otype, trigger in (("SL", "STOP_MARKET", sl_price), ("TP", "TAKE_PROFIT_MARKET", tp_price)):
        if not trigger:
            continue
        placed = False
        current_trigger = trigger
        for attempt in range(4):
            try:
                await exchange.create_order(
                    symbol, otype, close_side, amount,
                    params={**base, "stopPrice": current_trigger},
                )
                placed = True
                break
            except Exception as e:
                err_str = str(e)
                if "-2021" in err_str or "immediately trigger" in err_str.lower():
                    # SL/TP too close to current price — pull it further away
                    if atr_step > 0:
                        if label == "SL":
                            current_trigger = current_trigger - atr_step if close_side == "sell" else current_trigger + atr_step
                        else:  # TP
                            current_trigger = current_trigger + atr_step if close_side == "sell" else current_trigger - atr_step
                        logger.warning("⚡ %s -2021 %s — adjusting to %.6f (attempt %d)", label, symbol, current_trigger, attempt + 1)
                    else:
                        logger.error("⚡ %s -2021 %s — no ATR step, cannot adjust: %s", label, symbol, e)
                        break
                else:
                    if attempt == 3:
                        logger.error("⚡ %s order failed after 4 attempts %s: %s", label, symbol, e)
                await asyncio.sleep(0.3)
        if not placed:
            success = False
    return success


async def _apply_bracket_orders_with_retry(symbol: str, entry_side: str, amount: float, entry_params: dict) -> bool:
    """Wrapper that adds a 5-second fast retry attempt if the immediate SL/TP placement fails."""
    success = await _apply_bracket_orders(symbol, entry_side, amount, entry_params)
    if not success:
        logger.warning("⚠️ Immediate bracket placement failed for %s — scheduling out-of-band fast retry in 5s...", symbol)
        await asyncio.sleep(5)
        success = await _apply_bracket_orders(symbol, entry_side, amount, entry_params)
        if success:
            logger.info("🛡️ Out-of-band fast retry succeeded for %s", symbol)
        else:
            logger.error("🚨 Out-of-band fast retry also FAILED for %s. Relying on 60s BracketHealth polling loop.", symbol)
    return success


async def create_order_fast(
    symbol: str, order_type: str, side: str, amount: float, params: dict
) -> dict:
    """Place a MARKET order via Rust gRPC (low latency) or ccxt REST fallback.
    For limit orders: routed via REST only (Rust is market-only).
    IMPORTANT: stopLoss/takeProfit params are stripped for limit orders —
    Binance USDM rejects limit orders with bracket params in the same request.
    """
    binance_sym = SYMBOL_TO_BINANCE.get(symbol)
    has_bracket = "stopLoss" in params or "takeProfit" in params
    
    import time
    from rust_exec_shadow_client import rust_exec_shadow_execute

    if order_type.lower() != "market":
        logger.info("🔄 Routing %s order via ccxt REST API (Rust module is market-only)", order_type.upper())
        try:
            # FIX: Extract price explicitly — must be non-None for limit orders
            order_price = params.pop("price", None)
            if order_price is None:
                raise ValueError(
                    f"Limit order for {symbol} missing price — check pullback target_price calculation"
                )
            # FIX: Strip stopLoss/takeProfit for limit orders.
            # Binance USDM does NOT support bracket params on limit orders;
            # they will be placed separately after fill via _apply_bracket_orders.
            limit_params = {k: v for k, v in params.items() if k not in ("stopLoss", "takeProfit")}
            res = await exchange.create_order(symbol, order_type, side, amount, price=order_price, params=limit_params)
            return {
                "id": str(res.get("id")),
                "average": res.get("average"),
                "price": res.get("price") or order_price,
                "status": res.get("status", "NEW"),
                "_bracket_failed": False,  # brackets placed after fill via WS monitor
            }
        except Exception as e:
            logger.warning("REST fallback failed for %s order: %s", order_type, e)
            raise RuntimeError(f"REST limit order failed: {e}")

    import uuid as _uuid
    client_order_id = f"rust-{_uuid.uuid4().hex[:16]}"  # FIX: UUID4 eliminates sub-ms collisions
    rust_req = {
        "symbol": symbol,
        "side": side.upper(),
        "qty": amount,
        "order_type": "MARKET",
        "client_order_id": client_order_id,
        "idempotency_key": client_order_id,
        "meta": {"positionSide": str(params.get("positionSide", "BOTH"))}
    }
    if params.get("reduceOnly"):
        rust_req["meta"]["reduceOnly"] = "true"
        
    try:
        result = await rust_exec_shadow_execute(
            rust_req, 
            addr="127.0.0.1:50051", 
            timeout_sec=5.0, 
            logger=logger
        )
        if result and result.get("accepted"):
            logger.debug("🦀 Rust order filled: %s %s qty=%s", side.upper(), symbol, amount)
            bracket_failed = False
            if has_bracket:
                bracket_ok = await _apply_bracket_orders_with_retry(symbol, side, amount, params)
                bracket_failed = not bracket_ok
            return {
                "id": str(result.get("exchange_order_id", "")),
                "average": None,
                "price": None,
                "status": result.get("status", "FILLED"),
                "_bracket_failed": bracket_failed,
            }
        else:
            logger.warning("🦀 Rust order rejected: %s", result)
            raise RuntimeError(f"Rust order rejected: {result}. REST fallback is disabled.")
    except Exception as e:
        if isinstance(e, RuntimeError) and "Rust order rejected" in str(e):
            raise
        logger.warning("🦀 Rust exception: %s — checking exchange history before failing completely", e)
        try:
            await asyncio.sleep(0.5)
            recent_orders = await exchange.fetch_orders(symbol, limit=5)
            for o in recent_orders:
                raw_client_id = o.get("clientOrderId") or o.get("info", {}).get("clientOrderId")
                if raw_client_id == client_order_id:
                    logger.info("🦀 Rust order was successfully executed in background (found in history): %s", o.get("id"))
                    bracket_failed = False
                    if has_bracket:
                        bracket_ok = await _apply_bracket_orders_with_retry(symbol, side, amount, params)
                        bracket_failed = not bracket_ok
                    return {
                        "id": str(o.get("id")),
                        "average": o.get("average"),
                        "price": o.get("price"),
                        "status": o.get("status", "FILLED"),
                        "_bracket_failed": bracket_failed,
                    }
        except Exception as check_err:
            logger.error("🦀 Failed to verify order status on exchange: %s", check_err)
            raise RuntimeError(
                f"Exchange status verification failed after Rust exception: {check_err}. "
                "Aborting order. REST fallback is disabled."
            ) from check_err
            
        raise RuntimeError(f"Rust order execution failed and order not found in history. Error: {e}. REST fallback is disabled.")


# ==================== STATE ====================
_ohlcv_raw:     Dict[str, list] = collections.defaultdict(list)
_ohlcv_htf_raw: Dict[str, list] = collections.defaultdict(list)
_ohlcv_macro_raw: Dict[str, list] = collections.defaultdict(list)
ohlcv_cache:     Dict[str, list] = {}
ohlcv_htf_cache: Dict[str, list] = {}
ohlcv_macro_cache: Dict[str, list] = {}

latest_indicators:     Dict[str, dict] = {}
latest_indicators_htf: Dict[str, dict] = {}
latest_indicators_macro: Dict[str, dict] = {}
_bad_rsi_count: Dict[str, int]   = collections.defaultdict(int)
_bad_rsi_skip:  Dict[str, float] = {}

positions:          Dict[str, dict]  = {}
symbol_locks        = collections.defaultdict(asyncio.Lock)
positions_iter_lock = asyncio.Lock()
cooldown_map:       Dict[str, float] = {}
_bracket_sl_fail_streak: Dict[str, int] = collections.defaultdict(int)  # consec SL placement failures
_sym_loss_streak:   Dict[str, int]   = collections.defaultdict(int)  # consec losses per symbol
_sym_loss_cd_until: Dict[str, float] = {}  # loss-streak cooldown expiry timestamp
SYM_LOSS_STREAK_MAX  = 3      # after N consecutive losses → extended cooldown
SYM_LOSS_STREAK_CD   = 14400  # 4 hours in seconds
MAX_TRADES_PER_SYM_DAILY = int(os.getenv("MAX_TRADES_PER_SYM_DAILY", "6"))  # max trades per symbol per day
_sym_daily_trades:  Dict[str, int]   = collections.defaultdict(int)   # trades opened today per symbol
_sym_daily_reset_day: float = 0.0  # UTC day number of last reset
partial_closed:     Dict[str, int]   = {}  # 0=нет, 1=уровень1, 2=уровень2
POSITION_MODE_HEDGED: bool = False

tick_delta_cache: Dict[str, collections.deque] = collections.defaultdict(
    lambda: collections.deque(maxlen=5000)
)
ml_score_cache:  Dict[str, dict] = {}
_ml_model   = None
_ml_features: list = []
_ml_model_mtime: float = 0.0

orderbook_cache:        Dict[str, float] = {}
obi_cache:              Dict[str, float] = {}
ttl_lag_cache:          Dict[str, dict] = {}
book_bid_cache:         Dict[str, float] = {}
book_ask_cache:         Dict[str, float] = {}
book_ticker_ts:         Dict[str, float] = {}
funding_cache:          Dict[str, float] = {}
markprice_cache:        Dict[str, float] = {}
markprice_ts:           Dict[str, float] = {}
_trailing_price_fallback_ts: Dict[str, float] = {}
_trailing_gear_log_state: Dict[str, tuple] = {}
_free_margin_usdt: float = 0.0          # updated by account_monitor_task
_free_margin_ts:   float = 0.0          # timestamp of last fetch
oi_cache:               Dict[str, dict]  = {}
liquidation_cache:      Dict[str, dict]  = {}
liquidity_walls_cache:  Dict[str, dict]  = {}
market_structure_cache: Dict[str, dict]  = {}
aggression_cache:       Dict[str, dict]  = {}
news_cache:             Dict[str, tuple] = {}
pattern_cache:          Dict[str, tuple] = {}
liquidation_history:    List[dict]       = []
liquidation_history_lock = asyncio.Lock()

current_regime:      str   = "SIDEWAYS"
daily_pnl:           float = 0.0
daily_pnl_date             = date.today()
bot_stopped:         bool  = False
shutdown_requested:  bool  = False
session_peak_equity: float = 0.0
dataset_row_count:   int   = 0
_scan_counter:       int   = 0
pnl_lock = asyncio.Lock()  # Task 2: race condition guard
_ASYNCIO_CANCELLED_ERROR = asyncio.CancelledError


def _trailing_atr_zscore(data: dict) -> float:
    try:
        if data.get("atr_zscore") not in (None, ""):
            return float(data.get("atr_zscore") or 0.0)
        atr = float(data.get("atr") or 0.0)
        atr_avg = float(data.get("atr_avg") or 0.0)
        atr_std = float(data.get("atr_std") or 0.0)
        return (atr - atr_avg) / atr_std if atr_std > 0 else 0.0
    except Exception:
        return 0.0


def _trailing_context(symbol: str, side: str, data: dict, price: float, atr: float, profit_atr: float) -> dict:
    raw_z = _trailing_atr_zscore(data)
    z = min(max(raw_z, 0.0), max(0.0, TRAILING_ATR_ZSCORE_MAX))
    expansion = 1.0
    if TRAILING_ADAPTIVE_ATR_ENABLED:
        expansion = min(max(1.0 + z * TRAILING_ATR_ZSCORE_K, 1.0), max(1.0, TRAILING_ATR_MULT_MAX))

    vwap = float(data.get("vwap") or 0.0)
    if vwap > 0 and price > 0:
        dist_vwap = (price - vwap) / vwap
    else:
        try:
            dist_vwap = float(data.get("dist_vwap") or 0.0)
        except Exception:
            dist_vwap = 0.0

    htf = latest_indicators_htf.get(symbol) or {}
    try:
        rsi_htf = float(htf.get("rsi") or data.get("rsi_htf") or 50.0)
    except Exception:
        rsi_htf = 50.0

    side_u = str(side or "").upper()
    is_exhaustion = (
        (side_u == "LONG" and (dist_vwap >= TRAILING_GEAR_EXHAUST_VWAP_DIST or rsi_htf >= TRAILING_GEAR_HTF_RSI_HIGH))
        or (side_u == "SHORT" and (dist_vwap <= -TRAILING_GEAR_EXHAUST_VWAP_DIST or rsi_htf <= TRAILING_GEAR_HTF_RSI_LOW))
    )
    if is_exhaustion:
        gear = "G3_EXHAUSTION_LOG_ONLY"
    elif profit_atr >= ATR_TRAIL_TRIGGER:
        gear = "G2_TREND_RIDE"
    else:
        gear = "G1_BREAKEVEN"

    return {
        "gear": gear,
        "atr_zscore": raw_z,
        "expansion": expansion,
        "trail_mult": ATR_TRAIL_DIST * expansion,
        "dist_vwap": dist_vwap,
        "rsi_htf": rsi_htf,
    }


def _log_trailing_gear(symbol: str, side: str, ctx: dict, price: float, entry: float, atr: float, profit_atr: float) -> None:
    if not TRAILING_GEAR_LOG_ENABLED:
        return
    now = time.time()
    prev_gear, prev_ts = _trailing_gear_log_state.get(symbol, ("", 0.0))
    gear = str(ctx.get("gear") or "")
    if gear == prev_gear and now - float(prev_ts or 0.0) < TRAILING_GEAR_LOG_MIN_SEC:
        return
    _trailing_gear_log_state[symbol] = (gear, now)
    logger.info(
        "[AMR TRAIL_GEAR] %s %s gear=%s z=%.2f expansion=%.2f trail_mult=%.2f dist_vwap=%.3f rsi_htf=%.1f profit_atr=%.2f mark=%.8g entry=%.8g atr=%.8g",
        symbol,
        side,
        gear,
        float(ctx.get("atr_zscore") or 0.0),
        float(ctx.get("expansion") or 1.0),
        float(ctx.get("trail_mult") or ATR_TRAIL_DIST),
        float(ctx.get("dist_vwap") or 0.0),
        float(ctx.get("rsi_htf") or 0.0),
        profit_atr,
        price,
        entry,
        atr,
    )


# ── Gemini extensions ──
_gemini_session: Optional[aiohttp.ClientSession] = None  # shared session set in main()
# Dynamic score weights — updated by Gemini hourly (component → multiplier)
_dyn_weights: Dict[str, float] = {
    "RSI": 1.0, "DELTA": 1.0, "RVOL": 1.0, "AGG": 1.0, "HTF": 1.0,
    # IMPROVE-8: added MACD/EMA50/PA so Gemini can tune all score components
    "MACD": 1.0, "EMA50": 1.0, "PA": 1.0,
}
_dyn_weights_updated: float = 0.0  # last update timestamp
# Exit analysis cache — symbol → (timestamp, should_exit: bool)
_exit_analysis_cache: Dict[str, tuple] = {}
_EXIT_ANALYSIS_INTERVAL = int(os.getenv("GEMINI_EXIT_INTERVAL", "300"))  # 5 min per position, configurable
GEMINI_EXIT_ENABLED = os.getenv("GEMINI_EXIT_ENABLED", "false").lower() in ("1", "true", "yes")

# ── Claude AI extensions ──
_claude: Optional[object] = None  # ClaudeIntegration instance, set in main()
CLAUDE_SIGNAL_VALIDATION = os.getenv("CLAUDE_SIGNAL_VALIDATION", "true").lower() == "true"

# Optional Rust execution shadow client (no effect on live order routing)
try:
    from rust_exec_shadow_client import rust_exec_shadow_execute
except Exception:
    rust_exec_shadow_execute = None


# ==================== FIX-31: OHLCV DEDUP (O(1) append) ====================
def _insert_candles(existing_candles: list, new_candles: list) -> list:
    """O(1) амортизированная вставка — без сортировки всего словаря на каждом тике."""
    if not existing_candles:
        # FIX: extend in-place so _ohlcv_raw[symbol] is populated and not reset on next WS callback
        existing_candles.extend(list(c) for c in new_candles[-MAX_OHLCV_LEN:])
        return existing_candles[-MAX_OHLCV_LEN:]
    last_ts = int(existing_candles[-1][0])
    for c in new_candles:
        cts = int(c[0])
        if cts == last_ts:
            existing_candles[-1] = list(c)   # обновляем текущую свечу
        elif cts > last_ts:
            existing_candles.append(list(c))
            last_ts = cts
    
    # FIX: Bound memory leak by truncating in-place
    over = len(existing_candles) - MAX_OHLCV_LEN
    if over > 0:
        del existing_candles[:over]
            
    # FIX: Truncate the list IN PLACE so it doesn't grow infinitely and cause OOM
    if len(existing_candles) > MAX_OHLCV_LEN + 1000:
        del existing_candles[:-MAX_OHLCV_LEN]
        
    return existing_candles[-MAX_OHLCV_LEN:]


# ==================== NUMBA FALLBACK ====================
if _HAS_NUMBA:
    @_njit(fastmath=True)
    def _rvol_vwap_nb(highs, lows, closes, volumes):
        n = len(volumes)
        if n < 21:
            return 1.0, closes[-1]
        vol_sma = np.mean(volumes[-21:-1])
        rvol    = volumes[-2] / vol_sma if vol_sma > 0 else 1.0
        typical = (highs + lows + closes) / 3.0
        tv      = np.sum(volumes)
        vwap    = np.sum(typical * volumes) / tv if tv > 0 else closes[-1]
        return rvol, vwap

    def numba_rvol_vwap(h, l, c, v):
        return _rvol_vwap_nb(h, l, c, v)
else:
    def numba_rvol_vwap(highs, lows, closes, volumes):
        n = len(volumes)
        if n < 21:
            return 1.0, float(closes[-1])
        vol_sma = float(np.mean(volumes[-21:-1]))
        rvol    = float(volumes[-2]) / vol_sma if vol_sma > 0 else 1.0
        typical = (highs + lows + closes) / 3.0
        tv      = float(np.sum(volumes))
        vwap    = float(np.sum(typical * volumes) / tv) if tv > 0 else float(closes[-1])
        return rvol, vwap


# ==================== PERSISTENCE ====================
def save_positions():
    """Atomic write — write to temp file, then rename. Prevents WebUI from reading partial data."""
    tmp = POSITIONS_FILE + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(positions, f, indent=2, ensure_ascii=False)
        os.replace(tmp, POSITIONS_FILE)
    except Exception as e:
        logger.error("save_positions: %s", e)
        try:
            os.remove(tmp)
        except OSError:
            pass


_stale_position_tombstones: dict[str, float] = {}
_position_audit_cache: dict[str, dict] = {}


def drop_local_position_state(symbol: str, reason: str = "stale") -> None:
    """Remove a position from every local runtime cache after exchange says it is flat."""
    pos = positions.get(symbol)
    if isinstance(pos, dict):
        audit = {
            "score": pos.get("score"),
            "_filters": dict(pos.get("_filters") or {}),
            "entry_features": dict(pos.get("entry_features") or {}),
            "strategy": pos.get("strategy"),
            "strategy_version": pos.get("strategy_version"),
        }
        _position_audit_cache[symbol] = audit
    positions.pop(symbol, None)
    cooldown_map[symbol] = max(float(cooldown_map.get(symbol, 0.0) or 0.0), time.time())
    partial_closed.pop(symbol, None)
    _sl_last_sent.pop(symbol, None)
    _bracket_sl_fail_streak.pop(symbol, None)
    _stale_position_tombstones[symbol] = time.time()
    save_positions()
    logger.info("🧹 Local position cleanup %s (%s)", symbol, reason)
    
    # Automatically clean up any leftover bracket/conditional orders on the exchange
    try:
        fire_and_forget(cancel_symbol_orders(symbol))
    except Exception as _ce:
        logger.error("Failed to fire order cancellation in drop_local_position_state for %s: %s", symbol, _ce)


def load_pnl_state():
    """FIX-54: Load daily_pnl and session_peak_equity from disk to survive restarts."""
    global daily_pnl, daily_pnl_date, session_peak_equity
    if not os.path.exists(PNL_STATE_FILE):
        return
    try:
        with open(PNL_STATE_FILE, encoding="utf-8") as f:
            data = json.load(f)
        saved_date = date.fromisoformat(data.get("date", "1970-01-01"))
        if saved_date == date.today():
            daily_pnl           = float(data.get("daily_pnl", 0.0))
            session_peak_equity = float(data.get("session_peak_equity", 0.0))
            logger.info("FIX-54 PnL restored: %.2f (peak %.2f)", daily_pnl, session_peak_equity)
        else:
            logger.info("FIX-54 PnL state is from previous day, resetting")
    except Exception as e:
        logger.warning("load_pnl_state: %s", e)


def save_pnl_state():
    """FIX-54: Persist daily_pnl to disk so hourly Telegram shows correct value."""
    tmp = PNL_STATE_FILE + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({
                "date":               date.today().isoformat(),
                "daily_pnl":          daily_pnl,
                "session_peak_equity": session_peak_equity,
            }, f)
        os.replace(tmp, PNL_STATE_FILE)
    except Exception as e:
        logger.warning("save_pnl_state: %s", e)
        try:
            os.remove(tmp)
        except OSError:
            pass


def load_positions():
    global positions
    if os.path.exists(POSITIONS_FILE):
        try:
            with open(POSITIONS_FILE, encoding="utf-8") as f:
                loaded = json.load(f)
            changed = False
            normalized = {}
            for symbol, pos in loaded.items():
                fixed = normalize_position_state(pos)
                if not fixed:
                    changed = True
                    continue
                normalized[symbol] = fixed
                if fixed != pos:
                    changed = True
            positions = normalized
            logger.info("Loaded %d positions", len(positions))
            if changed:
                save_positions()
        except Exception as e:
            logger.error("load_positions: failed to parse %s: %s — resetting to empty",
                         POSITIONS_FILE, e)
            positions = {}


def _safe_float(value, default=0.0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _safe_ts_seconds(value) -> float:
    ts = _safe_float(value, 0.0)
    if ts <= 0:
        return 0.0
    return ts / 1000.0 if ts > 10**11 else ts


def _safe_bool(value) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "y"}
    return bool(value)


def _extract_trigger_price(order: dict) -> float:
    info = order.get("info") or {}
    for candidate in (
        order.get("triggerPrice"),
        order.get("stopPrice"),
        info.get("stopPrice"),
        info.get("triggerPrice"),
        info.get("activatePrice"),
    ):
        price = _safe_float(candidate, 0.0)
        if price > 0:
            return price
    return 0.0


def _extract_position_open_time(position_row: dict, fallback: float = 0.0) -> float:
    info = position_row.get("info") or {}
    for candidate in (
        position_row.get("timestamp"),
        position_row.get("lastUpdateTimestamp"),
        info.get("updateTime"),
        info.get("timestamp"),
        info.get("time"),
    ):
        ts = _safe_ts_seconds(candidate)
        if ts > 0:
            return ts
    return fallback


def normalize_position_state(pos: dict) -> dict:
    if not isinstance(pos, dict):
        return {}

    normalized = dict(pos)
    entry_features = normalized.get("entry_features") or {}
    trend = normalized.get("trend") or normalized.get("regime") or entry_features.get("trend")
    regime = normalized.get("regime") or trend
    local_regime = normalized.get("local_regime") or entry_features.get("local_regime")

    if trend:
        normalized["trend"] = trend
    if regime:
        normalized["regime"] = regime
    if local_regime:
        normalized["local_regime"] = local_regime

    if normalized.get("confidence") is None and entry_features.get("confidence") is not None:
        normalized["confidence"] = _safe_float(entry_features.get("confidence"), 0.0)
    if normalized.get("score") is None and entry_features.get("entry_score") is not None:
        normalized["score"] = _safe_float(entry_features.get("entry_score"), 0.0)

    if normalized.get("trail_sl") is None:
        normalized["trail_sl"] = 0.0

    entry_price = _safe_float(normalized.get("entry_price"), 0.0)
    amount = _safe_float(normalized.get("amount"), 0.0)
    if not _safe_float(normalized.get("size_usd"), 0.0) and entry_price > 0 and amount > 0:
        normalized["size_usd"] = round(entry_price * amount, 4)

    return normalized


def confidence_threshold_for_side(side: str, regime: str) -> float:
    is_sideways = regime == "SIDEWAYS"
    threshold = SIGNAL_THRESHOLD_SIDEWAYS if is_sideways else SIGNAL_THRESHOLD_TREND
    if side == "SHORT":
        threshold += SHORT_CONF_BONUS_SIDEWAYS if is_sideways else SHORT_CONF_BONUS_TREND
    return min(threshold, 0.95)


def score_threshold_for_side(side: str, base_threshold: int) -> int:
    return base_threshold + SHORT_SCORE_BONUS if side == "SHORT" else base_threshold


def normalize_rule_score(entry_score: int) -> float:
    """Map raw rule score to [0..1] for hybrid gating.
    Typical observed range is about -20..120, so we clamp to that band.
    """
    norm = (float(entry_score) + 20.0) / 140.0
    return max(0.0, min(1.0, norm))


def hybrid_threshold_for_side(side: str, regime: str) -> float:
    # SIDEWAYS uses lower threshold; trend regimes require higher quality.
    base = HYBRID_THRESHOLD_SIDEWAYS if regime == "SIDEWAYS" else HYBRID_THRESHOLD_TREND
    # Shorts are often harder in crypto up-drifts, so require slightly higher hybrid quality.
    if side == "SHORT":
        base += 0.01
    return max(0.05, min(base, 0.95))


def apply_symbol_cooldown(symbol: str, cooldown_seconds: float) -> None:
    """Store cooldown_map timestamp so the existing elapsed check honors any duration."""
    cooldown_map[symbol] = time.time() + max(0.0, float(cooldown_seconds)) - COOLDOWN_SECONDS


async def fetch_position_protection(symbol: str, side: str) -> dict:
    protection = {"sl": 0.0, "tp": 0.0, "open_time": 0.0}
    try:
        sl_orders, tp_orders = await _fetch_algo_sl_tp(symbol)
        if sl_orders:
            protection["sl"] = _algo_trigger_price(sl_orders[0])
        if tp_orders:
            protection["tp"] = _algo_trigger_price(tp_orders[0])
    except Exception as e:
        logger.debug("fetch_position_protection %s: %s", symbol, e)
    return protection


def parse_exchange_position_row(p: dict) -> Optional[dict]:
    """Parse a single raw ccxt position dict into a normalized position record.
    Returns None if the position is flat / unrecognizable.
    Used by fetch_live_position, reconcile_positions, and watch_positions_task
    to guarantee consistent side-parsing everywhere.
    """
    info = p.get("info") or {}
    contracts    = abs(_safe_float(p.get("contracts"), 0.0))
    position_amt = _safe_float(info.get("positionAmt"), 0.0)
    if contracts <= 0 and position_amt == 0:
        return None

    side_raw = str(p.get("side") or info.get("positionSide") or "").lower()
    if side_raw == "both":
        side_raw = ""

    if side_raw not in ("long", "short"):
        if position_amt > 0:
            side_raw = "long"
        elif position_amt < 0:
            side_raw = "short"
        else:
            return None

    amount = contracts if contracts > 0 else abs(position_amt)
    if amount <= 0:
        return None

    sym = p.get("symbol", "")
    return {
        "symbol":        sym,
        "side":          side_raw.upper(),
        "amount":        amount,
        "entry_price":   _safe_float(p.get("entryPrice") or info.get("entryPrice"), 0.0),
        "position_side": str(
            info.get("positionSide") or
            ("BOTH" if not POSITION_MODE_HEDGED else side_raw.upper())
        ).upper(),
    }


async def fetch_live_position(symbol: str) -> Optional[dict]:
    try:
        raw = await asyncio.wait_for(exchange.fetch_positions([symbol]), timeout=10.0)
    except Exception as e:
        # Network errors on testnet are common — log at debug to avoid noise
        logger.debug("fetch_live_position %s: %s", symbol, e)
        return None

    for pos in raw:
        if pos.get("symbol") != symbol:
            continue
        parsed = parse_exchange_position_row(pos)
        if parsed:
            return parsed

    return None


async def refresh_position_mode(symbol: Optional[str] = None):
    global POSITION_MODE_HEDGED
    probe_symbol = symbol or (SYMBOLS[0] if SYMBOLS else None)
    if not probe_symbol:
        return
    try:
        mode = await exchange.fetch_position_mode(probe_symbol)
        POSITION_MODE_HEDGED = bool(mode.get("hedged"))
        logger.info("🔀 Binance position mode: %s", "HEDGE" if POSITION_MODE_HEDGED else "ONE_WAY")
    except Exception as e:
        logger.warning("fetch_position_mode %s: %s", probe_symbol, e)


def build_entry_order_params(side: str, sl: float, tp: float) -> dict:
    params = {
        "positionSide": side if POSITION_MODE_HEDGED else "BOTH",
        "stopLoss": {"triggerPrice": round(sl, 6), "type": "market"},
        "takeProfit": {"triggerPrice": round(tp, 6), "type": "market"},
    }
    return params


def build_close_order_params(position_side: str) -> dict:
    params = {
        "positionSide": position_side if POSITION_MODE_HEDGED else "BOTH",
    }
    if not POSITION_MODE_HEDGED:
        params["reduceOnly"] = True
    return params


async def cancel_symbol_orders(symbol: str):
    # Cancel standard orders
    try:
        await exchange.cancel_all_orders(symbol)
    except Exception as e:
        logger.warning("Cancel orders %s: %s", symbol, e)

    # Cancel algo/conditional orders (STOP_MARKET, TAKE_PROFIT_MARKET)
    try:
        n = await _cancel_all_algo_orders_for_symbol(symbol)
        if n:
            logger.info("cancel_symbol_orders %s: cancelled %d algo orders", symbol, n)
    except Exception as e:
        logger.warning("Cancel algo orders %s: %s", symbol, e)


def save_ml_scores():
    try:
        with open("ml_scores.json", "w", encoding="utf-8") as f:
            json.dump(ml_score_cache, f, ensure_ascii=False)
    except Exception as e:
        logger.error("save_ml_scores: %s", e)


def load_ml_scores():
    global ml_score_cache
    if os.path.exists("ml_scores.json"):
        try:
            with open("ml_scores.json", encoding="utf-8") as f:
                ml_score_cache = json.load(f)
        except Exception as e:
            logger.warning("load_ml_scores: %s — resetting cache", e)
            ml_score_cache = {}


async def reconcile_positions():
    """
    FIX-45: Сверка positions_state.json с реальными позициями на бирже.
    Вызывается при старте после load_markets().
    Удаляет из локального стейта позиции, которых нет на бирже («призраки»).
    Добавляет в стейт позиции, которые есть на бирже, но отсутствуют локально.
    """
    global positions
    logger.info("🔄 Reconcile: проверяем биржу (локальный стейт: %d позиций)...", len(positions))
    try:
        # Fetch all live futures positions. Dynamic universe selection may remove
        # a symbol from SYMBOLS while the exchange position is still open; limiting
        # reconciliation to SYMBOLS would incorrectly delete that local state.
        raw = await exchange.fetch_positions()
    except Exception as e:
        logger.error("🔄 Reconcile fetch_positions error: %s — пропускаем", e)
        return

    # Строим карту реальных позиций: symbol → parsed row
    real: Dict[str, dict] = {}
    for p in raw:
        parsed = parse_exchange_position_row(p)
        if parsed:
            real[parsed["symbol"]] = parsed

    ghosts   = []
    restored = []

    # Снимок позиций ДО удаления — нужен для записи осиротевших в датасет
    _positions_snapshot = {sym: dict(pos) for sym, pos in positions.items()}

    for sym in list(positions.keys()):
        async with symbol_locks[sym]:
            if sym not in positions:
                continue  # Guard against deletion while waiting for lock
            if sym not in real:
                if positions[sym].get("_status") == "PENDING_LIMIT":
                    if time.time() > positions[sym].get("expires_at", float('inf')):
                        logger.warning("⏳ PENDING_LIMIT %s expired during reconcile — removing state", sym)
                        try:
                            await cancel_symbol_orders(sym)
                        except Exception as e:
                            logger.error("cancel_symbol_orders error for %s: %s", sym, e)
                        drop_local_position_state(sym, "startup_reconcile_expired")
                        continue
                    else:
                        continue
                ghosts.append(sym)
                logger.warning(
                    "👻 Reconcile: %s есть в стейте, но НЕТ на бирже — удаляем",
                    sym,
                )
                # --- [FIX] Ensure we also cancel any orphaned SL/TP orders on the exchange ---
                try:
                    await cancel_symbol_orders(sym)
                    logger.info(f"🧹 Canceled leftover orders for ghost {sym}")
                except Exception as e:
                    logger.error(f"Error canceling leftover orders for {sym}: {e}")
                # --------------------------------------------------------------------------
                drop_local_position_state(sym, "startup_reconcile_ghost")

    # Обратная проверка: позиции на бирже которых нет локально (или локально PENDING_LIMIT)
    for sym, parsed_row in real.items():
        async with symbol_locks[sym]:
            pos = positions.get(sym)
            if not pos or pos.get("_status") == "PENDING_LIMIT":
                if pos and pos.get("_status") == "PENDING_LIMIT":
                    logger.info("♻️ Reconcile: PENDING_LIMIT %s actually filled — updating state to OPEN", sym)
                    pos["_status"] = "OPEN"
                    pos["entry_price"] = parsed_row["entry_price"]
                    pos["amount"] = parsed_row["amount"]
                    pos["size_usd"] = round(parsed_row["entry_price"] * parsed_row["amount"], 4)
                    save_positions()
                    # Transition of PENDING_LIMIT to OPEN is normal behavior, not an unsynced restore.
                    # Send clear notification to Telegram.
                    await send_telegram(f"♻️ Исполнен лимитный ордер входа: {sym}\nПозиция открыта по цене {parsed_row['entry_price']}.")
                    
                    # Place SL/TP brackets immediately upon detecting limit order fill in reconcile!
                    if pos.get("sl") or pos.get("tp"):
                        logger.info("♻️ Reconcile: placing protective SL/TP brackets for %s", sym)
                        entry_params = {
                            "positionSide": (pos["side"] if POSITION_MODE_HEDGED else "BOTH"),
                            "stopLoss": {"stopPrice": pos.get("sl", 0.0)},
                            "takeProfit": {"stopPrice": pos.get("tp", 0.0)},
                        }
                        fire_and_forget(_apply_bracket_orders_with_retry(sym, pos["side"], parsed_row["amount"], entry_params))
                    continue
                
                # Пытаемся восстановить из биржевых данных
                try:
                    pos_data = next((p for p in raw if p.get("symbol") == sym), None)
                    if pos_data:
                        side     = parsed_row["side"]
                        contracts = parsed_row["amount"]
                        protection = await fetch_position_protection(sym, side)
                        row_sl = _safe_float(pos_data.get("stopLossPrice"), 0.0)
                        row_tp = _safe_float(pos_data.get("takeProfitPrice"), 0.0)
                        positions[sym] = normalize_position_state({
                            "side":        side,
                            "entry_price": parsed_row["entry_price"],
                            "amount":      contracts,
                            "leverage":    int(pos_data.get("leverage", LEVERAGE) or LEVERAGE),
                            "sl":          row_sl or protection.get("sl", 0.0),
                            "tp":          row_tp or protection.get("tp", 0.0),
                            "open_time":   _extract_position_open_time(pos_data, protection.get("open_time") or time.time()),
                            "trail_sl":    0.0,
                            "confidence":  None,
                            "score":       None,
                            "trend":       current_regime,
                            "regime":      current_regime,
                            "order_id":    "",
                            "size_usd":    round(parsed_row["entry_price"] * contracts, 4),
                            "_reconciled": True,   # маркер — SL/TP неизвестны
                        })
                        restored.append(sym)
                        logger.warning(
                            "🔁 Reconcile: %s есть на бирже, но НЕТ в стейте — восстанавливаем "
                            "(%s %.6f контрактов, entry=%.4f)",
                            sym, side, contracts, parsed_row["entry_price"],
                        )
                except Exception as e:
                    logger.error("Reconcile restore %s: %s", sym, e)

    if ghosts or restored:
        save_positions()
        msg_parts = []
        if ghosts:
            msg_parts.append(f"👻 Удалены призраки: {', '.join(ghosts)}")
        if restored:
            msg_parts.append(f"🔁 Восстановлены: {', '.join(restored)} (SL/TP неизвестны!)")
        await send_telegram("🔄 Reconcile при старте\n" + "\n".join(msg_parts))

        # Записываем осиротевшие позиции в датасет чтобы они отображались в статистике
        for _ghost_sym in ghosts:
            _ghost_pos = _positions_snapshot.get(_ghost_sym, {})
            if _ghost_pos.get("_status") == "PENDING_LIMIT":
                continue
            _side  = str(_ghost_pos.get("side") or "").upper()
            _entry = float(_ghost_pos.get("entry_price") or 0)
            _amount = float(_ghost_pos.get("amount") or 0)
            if not _side or _entry <= 0 or _amount <= 0:
                continue
            try:
                _ticker = await exchange.fetch_ticker(_ghost_sym)
                _exit_price = float(_ticker.get("last") or _ticker.get("close") or _entry)
            except Exception:
                _exit_price = _entry  # fallback: считаем безубыток
            _pnl = (_exit_price - _entry) * _amount if _side == "LONG" else (_entry - _exit_price) * _amount
            _outcome = "WIN" if _pnl > 0 else "LOSS"
            _pnl_pct, _pnl_r = compute_trade_outcome_metrics(_ghost_pos, _entry, _exit_price, _amount, _pnl)
            _open_ts = float(_ghost_pos.get("open_time") or 0)
            _hold = (time.time() - _open_ts) / 60.0 if _open_ts > 0 else 0.0
            try:
                _feats = build_features(_ghost_sym, _side.lower(), current_regime, 0,
                                        entry_price=_entry)
                await save_trade_sample(
                    symbol=_ghost_sym, side=_side,
                    features=_feats,
                    outcome=_outcome,
                    pnl=round(_pnl, 4),
                    exit_reason="orphaned_on_restart",
                    hold_minutes=round(_hold, 2),
                    pnl_pct=_pnl_pct,
                    pnl_r=_pnl_r,
                    entry_price=_entry,
                    exit_price=_exit_price,
                    amount=_amount,
                )
                logger.info("📝 Orphaned %s %s → dataset: pnl~%.4f (%s)",
                            _ghost_sym, _side, _pnl, _outcome)
            except Exception as _e:
                logger.warning("📝 Orphaned record failed %s: %s", _ghost_sym, _e)
    else:
        logger.info("✅ Reconcile: всё в порядке, стейт совпадает с биржей")


def load_ml_model():
    global _ml_model, _ml_features, _ml_model_mtime
    if not os.path.exists(MODEL_FILE):
        return False
    try:
        import joblib
        p = joblib.load(MODEL_FILE)
        _ml_model, _ml_features = p["model"], p["feature_cols"]
        _ml_model_mtime = os.path.getmtime(MODEL_FILE)
        logger.info(
            "🧠 ML loaded (%d features) filter=%s threshold=%.2f",
            len(_ml_features), ML_FILTER_ENABLED, ML_MIN_SCORE,
        )
        return True
    except Exception as e:
        logger.error("ML load: %s", e)
        return False


_ML_TREND_MAP = {"BEARISH": -1, "SIDEWAYS": 0, "BULLISH": 1}
_ML_LOCAL_REGIME_MAP = {"STRONG_BEARISH": -2, "BEARISH": -1, "SIDEWAYS": 0, "CHOP": 0, "NORMAL": 0, "BULLISH": 1, "STRONG_BULLISH": 2, "STRONG_TREND": 2}


def _ml_featurize(d: dict, side: str, symbol: str = "") -> list:
    """Вектор фичей для ML-модели — совпадает с train_ml.py FEATURE_COLS.

    IMPORTANT: this list is the single source of truth for ML feature order.
    build_features() and train_ml.py MUST use the same keys in the same order.
    Any addition here requires: (1) retrain the model, (2) update train_ml.py FEATURE_COLS.
    """
    import math
    rvol = d.get("rvol", 1)
    atr  = d.get("atr", 0)
    atr_norm = atr / (rvol + 1e-9) * 0.01
    now_utc   = datetime.now(timezone.utc)
    hour_utc  = float(now_utc.hour)
    dow_utc   = float(now_utc.weekday())
    hour_angle = 2 * math.pi * (hour_utc / 24.0)
    dow_angle  = 2 * math.pi * (dow_utc  / 7.0)
    trend = d.get("trend", current_regime)
    # Look up external caches when symbol is known
    htf_d  = latest_indicators_htf.get(symbol, {}) if symbol else {}
    ob_imb = orderbook_cache.get(symbol, 1.0) if symbol else d.get("ob_imbalance", 1.0)
    tick_d = _get_tick_delta(symbol) if symbol else 0.0
    fund   = funding_cache.get(symbol, 0) if symbol else d.get("funding", 0)
    # FIX-63: rsi_prev — reversal direction feature
    rsi_prev = d.get("rsi_prev", d.get("rsi", 50))
    rsi_delta = d.get("rsi", 50) - rsi_prev   # positive = RSI rising
    # FIX-63: real atr_std stored in calculate_indicators (was approximation)
    atr_avg = d.get("atr_avg", atr)
    atr_std = d.get("atr_std", atr_avg * 0.3)
    atr_zscore = (atr - atr_avg) / atr_std if atr_std > 0 else 0.0
    return [
        d.get("rsi", 50),
        htf_d.get("rsi", d.get("rsi_htf", 50)),
        rsi_prev,                              # FIX-63: added
        rsi_delta,                             # FIX-63: added (RSI momentum)
        min(rvol, 20),
        atr_norm,
        atr_zscore,                            # FIX-63: real zscore
        1 if d.get("macd_hist", 0) > 0 else -1,
        ob_imb,
        tick_d,
        fund * 1000,
        d.get("confidence", 0),
        1 if d.get("above_vwap", False) else 0,
        _ML_TREND_MAP.get(trend, 0),
        1 if side == "LONG" else -1,
        d.get("aggression_ratio", 0.5),
        min(d.get("candle_count", 0), 500),
        min(htf_d.get("candle_count", 0), 500),
        math.sin(hour_angle),
        math.cos(hour_angle),
        math.sin(dow_angle),
        math.cos(dow_angle),
        _ML_LOCAL_REGIME_MAP.get(d.get("local_regime", trend), 0),
    ]


def predict_ml_proba(d: dict, side: str, symbol: str = "") -> float:
    """Возвращает вероятность WIN [0..1]. Если модель не загружена — 0.5."""
    if _ml_model is None:
        return 0.5
    try:
        import numpy as np
        row = np.array([_ml_featurize(d, side, symbol)], dtype=float)
        return float(_ml_model.predict_proba(row)[0, 1])
    except Exception as e:
        logger.error("predict_ml_proba: %s", e)
        return 0.5


# ==================== BACKOFF ====================
async def watch_with_backoff(name: str, fn, max_b: int = 60):
    b = 1
    while True:
        try:
            await fn()
            b = 1
        except asyncio.CancelledError:
            raise
        except ccxt.BadSymbol as e:
            # Symbol temporarily not in exchange market cache (stale after WS disconnect)
            # Reload markets and retry with backoff
            logger.warning("%s markets stale, reloading | %s", name, e)
            try:
                await exchange.load_markets(reload=True)
            except Exception:
                pass
            await asyncio.sleep(b + random.uniform(0, 1))
            b = min(b * 2, max_b)
        except Exception as e:
            _emsg = str(e)
            if "GeneratorExit" in _emsg:
                break
            # Connection timeouts are transient/expected — log at DEBUG to reduce noise
            if "timeout" in _emsg.lower() or "connection" in _emsg.lower():
                logger.debug("%s reconnecting in %ss | %s", name, b, _emsg)
            else:
                logger.warning("%s retry in %ss | %s", name, b, e)
            await asyncio.sleep(b + random.uniform(0, 1))
            b = min(b * 2, max_b)


async def resilient_task(name: str, coro_fn, *args, max_b: int = 60):
    """Wrapper for standalone async tasks — auto-restarts on crash with backoff."""
    b = 1
    while True:
        try:
            await coro_fn(*args)
            break  # normal exit
        except asyncio.CancelledError:
            raise
        except Exception as e:
            if "GeneratorExit" in str(e):
                break
            logger.error("🔥 %s crashed: %s — restart in %ss", name, e, b)
            await asyncio.sleep(b + random.uniform(0, 1))
            b = min(b * 2, max_b)


# ==================== DAILY PNL ====================
def reset_daily_pnl_if_needed():
    global daily_pnl, daily_pnl_date, bot_stopped, session_peak_equity
    if date.today() != daily_pnl_date:
        daily_pnl           = 0.0
        daily_pnl_date      = date.today()
        bot_stopped         = False
        session_peak_equity = 0.0
        logger.info("📅 New day — PnL reset")


async def register_pnl(v: float):
    global daily_pnl, bot_stopped, session_peak_equity
    async with pnl_lock:
        reset_daily_pnl_if_needed()
        daily_pnl           += v
        session_peak_equity  = max(session_peak_equity, daily_pnl)
        logger.info("💰 PnL: %+.2f | Peak: %+.2f", daily_pnl, session_peak_equity)
        save_pnl_state()  # FIX-54: persist so hourly message shows correct value after restart
        if daily_pnl <= -DAILY_LOSS_LIMIT and not bot_stopped:
            bot_stopped = True
            fire_and_forget(send_telegram(f"🛑 Loss limit: {daily_pnl:.2f} USD"))


# ==================== JOURNAL ====================
TradeEventSink = Callable[[dict], None]
_trade_event_sinks: List[TradeEventSink] = []


def register_trade_event_sink(sink: TradeEventSink) -> None:
    """Register a synchronous listener for realized trade journal events."""
    if sink not in _trade_event_sinks:
        _trade_event_sinks.append(sink)


def _emit_trade_event(event: dict) -> None:
    for sink in list(_trade_event_sinks):
        try:
            sink(event)
        except Exception as exc:
            logger.debug("trade event sink failed: %s", exc)


class TradeJournal:
    def __init__(self):
        self._t: List[dict] = []

    def record(self, sym, side, pnl, out):
        event = {"symbol": sym, "side": side, "pnl": pnl,
                 "outcome": out, "ts": time.time()}
        self._t.append(event)
        _emit_trade_event(event)

    def stats(self) -> dict:
        if not self._t:
            return {"trades": 0, "winrate": 0.5, "profit_factor": 1.0, "total_pnl": 0.0}
        pnls   = [t["pnl"] for t in self._t]
        wins   = [p for p in pnls if p > 0]
        losses = [p for p in pnls if p <= 0]
        return {
            "trades":        len(self._t),
            "winrate":       len(wins) / len(self._t),
            "profit_factor": abs(sum(wins) / sum(losses)) if losses else float("inf"),
            "total_pnl":     sum(pnls),
        }

    def log_stats(self):
        s = self.stats()
        if s["trades"] > 0:
            logger.info(
                "📊 Journal: %d trades WR=%.0f%% PF=%.2f PnL=%+.2f",
                s["trades"], s["winrate"] * 100,
                s["profit_factor"], s["total_pnl"],
            )


journal = TradeJournal()


def load_journal_from_dataset():
    """Загружает историю сделок из training_dataset.jsonl в TradeJournal при старте."""
    if not os.path.exists(DATASET_FILE):
        return
    try:
        loaded = 0
        seen = set()
        with open(DATASET_FILE, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    r = json.loads(line)
                    if r.get("outcome") in ("WIN", "LOSS"):
                        key = (r.get("symbol"), round(r.get("ts", 0)), r.get("outcome"))
                        if key in seen:
                            continue
                        seen.add(key)
                        journal._t.append({
                            "symbol":  r.get("symbol", ""),
                            "side":    r.get("side", ""),
                            "pnl":     float(r.get("pnl", 0)),
                            "outcome": r.get("outcome"),
                            "ts":      r.get("ts", 0),
                        })
                        loaded += 1
                except Exception:
                    pass
        if loaded:
            logger.info("📖 Journal loaded: %d trades from dataset", loaded)
            journal.log_stats()
    except Exception as e:
        logger.error("load_journal_from_dataset: %s", e)


# ==================== EQUITY LOGGER ====================
class EquityCurveLogger:
    def __init__(self):
        self._last = time.time()

    async def run(self):
        while True:
            try:
                if aiofiles:
                    line = json.dumps({
                        "ts":        datetime.now(timezone.utc).isoformat(),
                        "equity":    round(daily_pnl, 2),
                        "peak":      round(session_peak_equity, 2),
                        "positions": len(positions),
                        "regime":    current_regime,
                    }, ensure_ascii=False) + "\n"
                    async with aiofiles.open(EQUITY_LOG_FILE, "a", encoding="utf-8") as f:
                        await f.write(line)
                if time.time() - self._last > 3600:
                    self._last = time.time()
                    # FIX-54: добавляем unrealized PNL из открытых позиций
                    unrealized = 0.0
                    for sym, pos in list(positions.items()):
                        if pos.get("_status") == "PENDING_LIMIT":
                            continue
                        ind = latest_indicators.get(sym, {})
                        price = ind.get("price", 0)
                        entry = pos.get("entry_price", 0)
                        amount = pos.get("amount", 0)
                        if price > 0 and entry > 0 and amount > 0:
                            if pos["side"] == "LONG":
                                unrealized += (price - entry) * amount
                            else:
                                unrealized += (entry - price) * amount
                    total_pnl = daily_pnl + unrealized
                    import psutil
                    cpu_usage = psutil.cpu_percent(interval=None)
                    ram_usage = psutil.virtual_memory().percent
                    await send_telegram(
                        f"📊 Hourly | Realized:{daily_pnl:+.2f} Unrealized:{unrealized:+.2f} "
                        f"Total:{total_pnl:+.2f} | "
                        f"Pos:{len(positions)}/{MAX_OPEN_POSITIONS} | {current_regime}\n"
                        f"🖥 CPU: {cpu_usage:.1f}% | RAM: {ram_usage:.1f}%"
                    )
            except Exception as e:
                logger.error("EquityLogger: %s", e)
            await asyncio.sleep(60)


equity_logger = EquityCurveLogger()


# ==================== INDICATORS ====================
def _is_bad_rsi(rsi: float) -> bool:
    return rsi == 0.0 or rsi == 100.0


def _htf_is_valid(htf: Optional[dict]) -> bool:
    if not htf:
        return False
    if htf.get("candle_count", 0) < 52:
        return False
    if _is_bad_rsi(htf.get("rsi", 50)):
        return False
    return True


def htf_confirms_long(htf: Optional[dict]) -> bool:
    if not _htf_is_valid(htf):
        return True
    # FIX-53: MACD убран из hard-block — в боковике MACD на HTF часто противоречит
    # сигналам LTF, блокируя 100% входов. Теперь только RSI проверяется как блок;
    # MACD используется как boost в HTFFilter.
    return htf["rsi"] < 76


def htf_confirms_short(htf: Optional[dict]) -> bool:
    if not _htf_is_valid(htf):
        return True
    # Symmetric with htf_confirms_long: block only at extreme overbought
    return htf["rsi"] > 24


def get_volume_profile_poc(ohlcv: list) -> float:
    if len(ohlcv) < 30:
        return float(ohlcv[-1][4]) if ohlcv else 0.0
    candles = ohlcv[-VP_LOOKBACK:]
    prices, volumes = [], []
    for c in candles:
        h, l, v = float(c[2]), float(c[3]), float(c[5])
        if v <= 0 or h <= l:
            continue
        steps = max(5, int(v ** 0.3))
        prices.extend(np.linspace(l, h, steps))
        volumes.extend([v / steps] * steps)
    if not prices:
        return float(ohlcv[-1][4])
    pa, va = np.array(prices, dtype=float), np.array(volumes, dtype=float)
    hist, edges = np.histogram(pa, bins=VP_BINS, weights=va,
                               range=(pa.min(), pa.max()))
    idx = int(np.argmax(hist))
    return float((edges[idx] + edges[idx + 1]) / 2)


def detect_price_action(highs: np.ndarray, lows: np.ndarray, closes: np.ndarray,
                        atr: float, lookback: int = 20) -> dict:
    """
    Detect key price action patterns on recent candles:

    1. Swing levels (S/R) — local highs/lows over last `lookback` candles
    2. Liquidity sweep — price pierced a swing level and reversed (stop hunt)
    3. Break of Structure (BOS) — price closed beyond the last swing high/low
    4. Change of Character (CHoCH) — BOS in opposite direction after a trend

    Returns dict with keys:
      swing_high, swing_low       — nearest key levels
      sweep_long, sweep_short     — bool: liquidity sweep that favours entry
      bos_long, bos_short         — bool: BOS confirming direction
      pa_bias                     — 'LONG' | 'SHORT' | 'NEUTRAL'
    """
    result = {
        "swing_high": 0.0, "swing_low": 0.0,
        "sweep_long": False, "sweep_short": False,
        "bos_long":   False, "bos_short":  False,
        "pa_bias":    "NEUTRAL",
    }
    try:
        n = min(lookback, len(highs))
        if n < 5 or atr <= 0:
            return result

        h = highs[-n:]
        l = lows[-n:]
        c = closes[-n:]

        # --- Swing highs/lows: a candle is a swing high if it's the highest of 3 neighbours ---
        swing_highs = []
        swing_lows  = []
        for i in range(2, n - 1):
            is_sh = h[i] > h[i-1] and h[i] > h[i-2] and (i + 1 >= n or h[i] > h[i+1])
            is_sl = l[i] < l[i-1] and l[i] < l[i-2] and (i + 1 >= n or l[i] < l[i+1])
            if is_sh:
                swing_highs.append((i, h[i]))
            if is_sl:
                swing_lows.append((i, l[i]))

        # Most recent swing (highest index)
        last_swing_high = max(swing_highs, key=lambda x: x[0], default=None)
        last_swing_low  = max(swing_lows,  key=lambda x: x[0], default=None)

        if last_swing_high:
            result["swing_high"] = round(float(last_swing_high[1]), 6)
        if last_swing_low:
            result["swing_low"] = round(float(last_swing_low[1]), 6)

        price  = float(c[-1])
        prev_c = float(c[-2]) if n >= 2 else price
        prev_l = float(l[-2]) if n >= 2 else float(l[-1])
        prev_h = float(h[-2]) if n >= 2 else float(h[-1])

        # --- Liquidity sweep (stop hunt) ---
        # Sweep LONG setup: price pierced below swing low then closed back above it
        if last_swing_low:
            sw_l = last_swing_low[1]
            if prev_l < sw_l and price > sw_l:
                result["sweep_long"] = True

        # Sweep SHORT setup: price pierced above swing high then closed back below it
        if last_swing_high:
            sw_h = last_swing_high[1]
            if prev_h > sw_h and price < sw_h:
                result["sweep_short"] = True

        # --- Break of Structure ---
        # BOS LONG: current close breaks above the most recent swing high
        if last_swing_high and price > last_swing_high[1] and prev_c <= last_swing_high[1]:
            result["bos_long"] = True

        # BOS SHORT: current close breaks below the most recent swing low
        if last_swing_low and price < last_swing_low[1] and prev_c >= last_swing_low[1]:
            result["bos_short"] = True

        # --- Bias ---
        long_signals  = int(result["sweep_long"])  + int(result["bos_long"])
        short_signals = int(result["sweep_short"]) + int(result["bos_short"])
        if long_signals > short_signals:
            result["pa_bias"] = "LONG"
        elif short_signals > long_signals:
            result["pa_bias"] = "SHORT"

    except Exception as e:
        logger.debug("detect_price_action error: %s", e)

    return result


def calculate_indicators(ohlcv: list) -> Optional[dict]:
    if len(ohlcv) < MIN_CANDLES:
        return None
    unique_cnt   = len(set(int(c[0]) for c in ohlcv))
    unique_ratio = round(unique_cnt / len(ohlcv), 3)
    if unique_cnt < MIN_CANDLES:
        return None

    closes  = np.array([float(c[4]) for c in ohlcv], dtype=float)
    highs   = np.array([float(c[2]) for c in ohlcv], dtype=float)
    lows    = np.array([float(c[3]) for c in ohlcv], dtype=float)
    volumes = np.array([float(c[5]) for c in ohlcv], dtype=float)

    price_range = closes.max() - closes.min()
    if price_range < closes.mean() * 0.0001:
        return None

    rsi_arr = talib.RSI(closes, timeperiod=14)
    if rsi_arr is None or np.isnan(rsi_arr[-1]):
        return None
    rsi = float(rsi_arr[-1])
    rsi_prev = float(rsi_arr[-2]) if len(rsi_arr) >= 2 and not np.isnan(rsi_arr[-2]) else rsi

    ema50_arr = talib.EMA(closes, timeperiod=50)
    if ema50_arr is None or np.isnan(ema50_arr[-1]):
        return None
    ema50 = float(ema50_arr[-1])

    _, _, macdhist = talib.MACD(closes, fastperiod=12, slowperiod=26, signalperiod=9)
    if macdhist is None or np.isnan(macdhist[-1]):
        return None
    macd_hist = float(macdhist[-1])

    atr_arr = talib.ATR(highs, lows, closes, timeperiod=ATR_LENGTH)
    if atr_arr is None or np.isnan(atr_arr[-1]):
        return None
    atr   = float(atr_arr[-1])
    v_atr = atr_arr[~np.isnan(atr_arr)]
    atr_avg = float(np.mean(v_atr[-20:])) if len(v_atr) >= 1 else atr
    # FIX-63: real ATR std (was hardcoded atr_avg*0.3 approximation in build_features)
    atr_std = float(np.std(v_atr[-20:])) if len(v_atr) >= 2 else atr_avg * 0.3

    obv        = talib.OBV(closes, volumes)
    rvol, vwap = numba_rvol_vwap(highs, lows, closes, volumes)

    last_candles = [
        {"open":   round(c[1], 6), "high":  round(c[2], 6),
         "low":    round(c[3], 6), "close": round(c[4], 6),
         "volume": round(c[5], 2)}
        for c in ohlcv[-30:]
    ]

    recent    = ohlcv[-AGG_LOOKBACK:] if len(ohlcv) >= AGG_LOOKBACK else ohlcv
    bull_vol  = sum(float(c[5]) for c in recent if float(c[4]) >= float(c[1]))
    bear_vol  = sum(float(c[5]) for c in recent if float(c[4]) <  float(c[1]))
    total_vol = bull_vol + bear_vol
    agg_ratio = bull_vol / total_vol if total_vol > 0 else 0.5

    poc = get_volume_profile_poc(ohlcv)

    return {
        "price":       float(closes[-1]),
        "rsi":         rsi,
        "rsi_prev":    rsi_prev,
        "ema50":       ema50,
        "macd_hist":   macd_hist,
        "atr":         atr,
        "atr_avg":     atr_avg,
        "atr_std":     atr_std,
        "obv_trend":   "rising" if len(obv) > 1 and obv[-1] > obv[-2] else "falling",
        "above_vwap":  bool(closes[-1] > vwap),
        "rvol":        float(rvol),
        "vwap":        float(vwap),
        "last_candles": last_candles,
        "poc":          poc,
        "aggression_ratio": float(agg_ratio),
        "highs_arr":   highs,
        "lows_arr":    lows,
        "candle_count":  unique_cnt,
        "unique_ratio":  unique_ratio,
        "price_range_pct": round(price_range / closes.mean() * 100, 4),
        "pa": detect_price_action(highs, lows, closes, atr),
        "_htf_pa_pending": True,  # PA will be enriched with HTF data in scan loop
    }


# ==================== MARKET DATA ====================
def get_orderbook_bias(symbol: str) -> str:
    imb = orderbook_cache.get(symbol)
    if imb is None:                  return "NEUTRAL"
    if imb > OB_BULLISH_THRESHOLD:   return "BULLISH"
    if imb < OB_BEARISH_THRESHOLD:   return "BEARISH"
    return "NEUTRAL"


def get_liquidation_signal(symbol: str) -> Optional[str]:
    b = SYMBOL_TO_BINANCE.get(symbol)
    if not b:
        return None
    liq = liquidation_cache.get(b)
    if not liq or time.time() - liq.get("time", 0) > LIQUIDATION_TTL:
        return None
    return "LONG" if liq["side"] == "BUY" else ("SHORT" if liq["side"] == "SELL" else None)


def funding_allows_trade(symbol: str, side: str) -> bool:
    rate = funding_cache.get(symbol)
    if rate is None:                                   return True
    if side == "LONG"  and rate >  FUNDING_THRESHOLD: return False
    if side == "SHORT" and rate < -FUNDING_THRESHOLD: return False
    return True


def get_oi_signal(symbol: str) -> Optional[str]:
    oi = oi_cache.get(symbol)
    if not oi:
        return None
    d = oi.get("delta_pct", 0)
    return "TREND" if d > OI_DELTA_THRESHOLD else ("WEAK" if d < -OI_DELTA_THRESHOLD else None)


def detect_mm_trap(symbol: str, data: dict = None) -> bool:
    imb = orderbook_cache.get(symbol)
    if imb is not None and (imb > MM_TRAP_HIGH or imb < MM_TRAP_LOW):
        return True
    
    # Advanced Trap Detection (Absorption / Fake Breakouts)
    if data:
        pa = data.get("pa", {})
        delta = tick_delta_cache.get(symbol, [])
        recent_delta = sum(v for ts, v in delta if ts > time.time() - 60) if delta else 0.0
        
        # Fake Breakout Long: BOS Long triggered but heavy market selling (absorption)
        if pa.get("bos_long") and recent_delta < -50000:
            return True
            
        # Fake Breakout Short: BOS Short triggered but heavy market buying (absorption)
        if pa.get("bos_short") and recent_delta > 50000:
            return True

    return False


DELTA_MIN_TRADES = int(os.getenv("DELTA_MIN_TRADES", "5"))  # min trades to trust delta signal

def _get_tick_delta(symbol: str) -> float:
    dq = tick_delta_cache.get(symbol)
    if not dq:
        return 0.0
    recent = [v for ts, v in dq if ts > time.time() - DELTA_WINDOW_SEC]
    if len(recent) < DELTA_MIN_TRADES:  # too few trades → unreliable on testnet
        return 0.0
    total = sum(abs(v) for v in recent)
    return sum(recent) / total if total > 0 else 0.0


async def _append_liq_history(b_sym: str, usd: float):
    async with liquidation_history_lock:
        liquidation_history.append({"sym": b_sym, "usd": usd, "time": time.time()})
        cutoff = time.time() - LIQ_CLUSTER_WINDOW * 2
        liquidation_history[:] = [e for e in liquidation_history if e["time"] > cutoff]


async def detect_liq_cluster(symbol: str) -> bool:
    if TRAINING_MODE:
        return False
    b = SYMBOL_TO_BINANCE.get(symbol)
    if not b:
        return False
    cutoff = time.time() - LIQ_CLUSTER_WINDOW
    async with liquidation_history_lock:
        total = sum(
            e["usd"] for e in liquidation_history
            if e["sym"] == b and e["time"] > cutoff
        )
    return total > LIQ_CLUSTER_USD


# ==================== MARKET STRUCTURE ====================
def find_strong_wall(levels: list) -> tuple:
    if not levels:
        return None, 0.0
    vols   = [v for _, v in levels]
    avg    = float(np.mean(vols)) if vols else 1.0
    strong = [(p, v) for p, v in levels if v > avg * WALL_MULTIPLIER]
    return max(strong, key=lambda x: x[1]) if strong else (None, 0.0)


def _find_swings(highs, lows, n: int = MS_SWING_LOOKBACK):
    sh, sl = [], []
    for i in range(n, len(highs) - n):
        if highs[i] == np.max(highs[max(0, i - n):i + n + 1]):
            sh.append((i, float(highs[i])))
        if lows[i] == np.min(lows[max(0, i - n):i + n + 1]):
            sl.append((i, float(lows[i])))
    return sh[-MS_SWING_HISTORY:], sl[-MS_SWING_HISTORY:]


def analyze_market_structure(symbol: str, data: dict) -> dict:
    h, l = data.get("highs_arr"), data.get("lows_arr")
    if h is None or l is None or len(h) < MS_SWING_LOOKBACK * 3:
        return {"trend": "UNKNOWN", "swing_highs": [], "swing_lows": []}
    sh, sl = _find_swings(h, l)
    if len(sh) < 2 or len(sl) < 2:
        return {"trend": "CHOPPY", "swing_highs": sh, "swing_lows": sl}
    hh = sh[-1][1] > sh[-2][1]; hl = sl[-1][1] > sl[-2][1]
    lh = sh[-1][1] < sh[-2][1]; ll = sl[-1][1] < sl[-2][1]
    trend = "UPTREND" if (hh and hl) else ("DOWNTREND" if (lh and ll) else "CHOPPY")
    res   = {"trend": trend, "swing_highs": sh, "swing_lows": sl}
    market_structure_cache[symbol] = res
    return res


def is_in_liquidity_zone(symbol: str, data: dict) -> bool:
    if TRAINING_MODE:
        return False
    price = data.get("price", 0)
    if price <= 0:
        return False
    ms    = market_structure_cache.get(symbol, {})
    zones = (
        [p for _, p in ms.get("swing_highs", [])] +
        [p for _, p in ms.get("swing_lows",  [])]
    )
    base   = round(price / PLE_ROUND_NUMBER_STEP) * PLE_ROUND_NUMBER_STEP
    zones += [base + m * PLE_ROUND_NUMBER_STEP for m in range(-3, 4)]
    return any(z > 0 and abs(price - z) / price < PLE_ZONE_BUFFER for z in zones)


def detect_stop_hunt(symbol: str, data: dict, side: str) -> bool:
    c = data.get("last_candles", [])
    if len(c) < 8:
        return False
    price, liq = data["price"], get_liquidation_signal(symbol)
    if side == "LONG":
        lo = min(x["low"] for x in c[:-1])
        return (c[-1]["low"] <= lo * (1 + STOP_HUNT_SWEEP_PCT)
                and liq == "SHORT"
                and price > lo * (1 + STOP_HUNT_RECOVER_PCT))
    if side == "SHORT":
        hi = max(x["high"] for x in c[:-1])
        return (c[-1]["high"] >= hi * (1 - STOP_HUNT_SWEEP_PCT)
                and liq == "LONG"
                and price < hi * (1 - STOP_HUNT_RECOVER_PCT))
    return False


def detect_sweep_cont(symbol: str, data: dict, side: str) -> bool:
    c = data.get("last_candles", [])
    if len(c) < 6:
        return False
    price, liq = data["price"], get_liquidation_signal(symbol)
    if side == "LONG":
        hi = max(x["high"] for x in c[:-2])
        return (c[-1]["high"] > hi and price > hi
                and c[-1]["close"] > hi and liq == "LONG")
    if side == "SHORT":
        lo = min(x["low"] for x in c[:-2])
        return (c[-1]["low"] < lo and price < lo
                and c[-1]["close"] < lo and liq == "SHORT")
    return False


# ==================== SELF-LEARNING ====================
def compute_trade_outcome_metrics(pos: dict, entry: float, exit_price: float, amount: float,
                                  pnl: float) -> tuple[float, float]:
    notional_usd = entry * amount if entry > 0 and amount > 0 else 0.0
    pnl_pct = pnl / notional_usd if notional_usd > 0 else 0.0

    risk_usd = 0.0
    sl = float(pos.get("sl", 0.0) or 0.0)
    side = pos.get("side", "LONG")
    if entry > 0 and amount > 0 and sl > 0:
        if side == "LONG":
            risk_usd = max((entry - sl) * amount, 0.0)
        else:
            risk_usd = max((sl - entry) * amount, 0.0)

    pnl_r = pnl / risk_usd if risk_usd > 0 else 0.0
    return pnl_pct, pnl_r


async def record_realized_trade(symbol: str, pos: dict, exit_price: float, amount: float,
                                pnl: float, exit_reason: str,
                                hold_minutes: float | None = None) -> tuple[str, float, float]:
    pnl_pct, pnl_r = compute_trade_outcome_metrics(
        pos, pos.get("entry_price", 0.0), exit_price, amount, pnl
    )
    await register_pnl(pnl)
    outcome = "WIN" if pnl > 0 else "LOSS"
    journal.record(symbol, pos["side"], pnl, outcome)
    journal.log_stats()
    await save_trade_sample(
        symbol, pos["side"],
        pos.get("entry_features") or build_features(
            symbol, pos["side"], pos.get("trend", current_regime), pos.get("confidence", 0),
            entry_price=pos.get("entry_price"), sl=pos.get("sl"), tp=pos.get("tp"),
        ),
        outcome, pnl,
        exit_reason=exit_reason,
        hold_minutes=hold_minutes if hold_minutes is not None else (time.time() - pos.get("open_time", time.time())) / 60,
        pnl_pct=pnl_pct,
        pnl_r=pnl_r,
        entry_price=pos.get("entry_price"),
        exit_price=exit_price,
        amount=amount,
    )
    return outcome, pnl_pct, pnl_r


def _trade_fee_usdt(trade: dict) -> float:
    fee = trade.get("fee") if isinstance(trade, dict) else {}
    if not isinstance(fee, dict):
        return 0.0
    currency = str(fee.get("currency") or "").upper()
    cost = abs(_safe_float(fee.get("cost"), 0.0))
    return cost if not currency or currency == "USDT" else 0.0


def _trade_realized_pnl(trade: dict) -> float:
    info = trade.get("info") if isinstance(trade, dict) else {}
    if not isinstance(info, dict):
        return 0.0
    return _safe_float(info.get("realizedPnl"), 0.0)


def _infer_flat_exit_reason(pos: dict, exit_price: float, fallback: str) -> str:
    if exit_price > 0:
        tolerance = max(exit_price * 0.0015, 1e-12)
        sl = _safe_float(pos.get("sl"), 0.0)
        tp = _safe_float(pos.get("tp"), 0.0)
        if sl > 0 and abs(exit_price - sl) <= tolerance:
            return "exchange_sl_tp"
        if tp > 0 and abs(exit_price - tp) <= tolerance:
            return "exchange_sl_tp"
    return fallback or "manual_or_external_close"


def estimate_roundtrip_fees(entry_price: float, exit_price: float, amount: float) -> float:
    entry_notional = max(float(entry_price or 0.0) * float(amount or 0.0), 0.0)
    exit_notional = max(float(exit_price or 0.0) * float(amount or 0.0), 0.0)
    return entry_notional * FEE_FALLBACK_ENTRY_RATE + exit_notional * FEE_FALLBACK_EXIT_RATE


async def fetch_exchange_flat_execution(symbol: str, pos: dict) -> Optional[dict]:
    """Recover real exchange close execution for a position that vanished externally.

    Binance can close a stop order with multiple fills. Local state may already have
    a reduced amount when the stale cleanup runs, so use myTrades/income fields as
    the source of truth for amount, weighted exit, realized PnL, and commissions.
    """
    side = str(pos.get("side") or "").upper()
    entry = _safe_float(pos.get("entry_price"), 0.0)
    if side not in ("LONG", "SHORT") or entry <= 0:
        return None

    open_time = _safe_float(pos.get("open_time"), 0.0)
    since_sec = max(open_time - 30.0, time.time() - 6 * 3600) if open_time > 0 else time.time() - 6 * 3600
    since_ms = int(since_sec * 1000)
    close_side = "buy" if side == "SHORT" else "sell"

    trades: list[dict] = []
    close_trades: list[dict] = []
    fee_total = 0.0
    attempts = max(EXCHANGE_FLAT_EXEC_RETRIES, 1)
    for attempt in range(attempts):
        try:
            trades = await exchange.fetch_my_trades(symbol, since=since_ms, limit=100)
        except Exception as exc:
            logger.debug("fetch_exchange_flat_execution %s: fetch_my_trades failed: %s", symbol, exc)
            trades = []

        close_trades = []
        fee_total = 0.0
        for trade in trades or []:
            amount = _safe_float(trade.get("amount"), 0.0)
            price = _safe_float(trade.get("price"), 0.0)
            if amount <= 0 or price <= 0:
                continue
            fee_total += _trade_fee_usdt(trade)
            if str(trade.get("side") or "").lower() == close_side:
                close_trades.append(trade)

        if close_trades:
            break
        if attempt + 1 < attempts:
            await asyncio.sleep(max(EXCHANGE_FLAT_EXEC_RETRY_DELAY, 0.0))

    if not close_trades:
        logger.info(
            "fetch_exchange_flat_execution %s: no close fills after %d tries since=%d",
            symbol,
            attempts,
            since_ms,
        )
        return None

    close_amount = sum(_safe_float(t.get("amount"), 0.0) for t in close_trades)
    if close_amount <= 0:
        return None
    exit_notional = sum(_safe_float(t.get("price"), 0.0) * _safe_float(t.get("amount"), 0.0) for t in close_trades)
    exit_price = exit_notional / close_amount if exit_notional > 0 else 0.0
    if exit_price <= 0:
        return None

    realized_values = [_trade_realized_pnl(t) for t in close_trades]
    realized_pnl = sum(realized_values)
    if any(abs(v) > 1e-12 for v in realized_values):
        gross_pnl = realized_pnl
    else:
        gross_pnl = (exit_price - entry) * close_amount if side == "LONG" else (entry - exit_price) * close_amount
    pnl = gross_pnl - fee_total
    return {
        "amount": close_amount,
        "exit_price": exit_price,
        "gross_pnl": gross_pnl,
        "fee": fee_total,
        "pnl": pnl,
        "fills": len(close_trades),
        "source": "my_trades",
    }


async def save_near_sample(symbol: str, side: str, score: int, threshold: int):
    """Log near-threshold signals to near_signals.jsonl (separate from main dataset).
    4 safety barriers: per-symbol rate limit, hourly cap, dedup key, separate file.
    """
    global _near_hourly_count, _near_hour_ts
    now = time.time()

    # Барьер 1: разрешенный диапазон
    if score < threshold * NEAR_SIGNALS_RATIO:
        return

    # Барьер 2: rate limit на символ+сторону (600 сек = 10 мин)
    key = f"{symbol}:{side}"
    if now - _near_last_ts.get(key, 0) < NEAR_RATE_PER_SYMBOL:
        return

    # Барьер 3: лимит 20 записей в час
    if now - _near_hour_ts >= 3600:
        _near_hourly_count = 0
        _near_hour_ts = now
    if _near_hourly_count >= NEAR_MAX_PER_HOUR:
        return

    _near_last_ts[key] = now
    _near_hourly_count += 1

    features = build_features(symbol, side, current_regime, 0.0,
                              entry_score=score, score_threshold=threshold)
    sample = {
        "schema_version": 3,
        "ts": now, "dt": datetime.now(timezone.utc).isoformat(),
        "symbol": symbol, "side": side,
        "regime": current_regime,
        "type": "near",
        "score": score,
        "threshold": threshold,
        "features": features,
        "outcome": None,
        "pnl": None,
    }
    try:
        if aiofiles:
            async with aiofiles.open(NEAR_SIGNALS_FILE, "a", encoding="utf-8") as f:
                await f.write(json.dumps(sample, ensure_ascii=False) + "\n")
    except Exception as e:
        logger.error("Near signals: %s", e)


def _normalize_exit_reason(raw: str) -> str:
    """Normalize free-form exit_reason string to a stable categorical value for ML."""
    if not raw:
        return "unknown"
    r = raw.lower().strip()
    if r in {"stop_loss", "stop-loss"} or r.startswith("stop-loss") or r.startswith("stop_loss"):
        return "stop_loss"
    if r in {"take_profit", "take-profit"} or r.startswith("take-profit") or r.startswith("take_profit"):
        return "take_profit"
    if r.startswith("trail"):
        return "trailing_stop"
    if r == "exchange_sl_tp":
        return "exchange_sl_tp"
    if "hard_cap" in r or "hard-cap" in r:
        return "hard_cap"
    if "max-hold" in r or "max hold" in r or "time_exit" in r:
        return "max_hold"
    if "max-loss" in r or "max_loss" in r:
        return "max_loss"
    if "gemini" in r:
        return "gemini_exit"
    if "entry_slippage" in r:
        return "entry_slippage_guard"
    if "bracket" in r:
        return "bracket_failed"
    if (
        "reconciled" in r
        or "ghost" in r
        or "orphan" in r
        or "already_flat" in r
        or "flat_during_retry" in r
        or "stale" in r
        or "no_live" in r
    ):
        return "auto_reconciled"
    if "manual" in r:
        return "manual"
    return "other"


def _resolve_exit_reason(raw: str, pos: dict | None = None, exit_price=None, pnl=None) -> str:
    """Normalize exit reason and split exchange bracket exits into SL/TP when possible."""
    reason = _normalize_exit_reason(raw)
    pos = pos if isinstance(pos, dict) else {}
    px = _first_float(exit_price)

    if reason == "exchange_sl_tp" and px and px > 0:
        sl = _first_float(pos.get("sl"), pos.get("initial_sl"))
        tp = _first_float(pos.get("tp"), pos.get("take_profit"))
        trail_sl = _first_float(pos.get("trail_sl"))
        tolerance = max(abs(px) * 0.0025, 1e-12)
        if trail_sl and abs(px - trail_sl) <= tolerance:
            return "trailing_stop"
        if sl and abs(px - sl) <= tolerance:
            return "stop_loss"
        if tp and abs(px - tp) <= tolerance:
            return "take_profit"
        pnl_value = _first_float(pnl)
        if pnl_value is not None:
            return "take_profit" if pnl_value > 0 else "stop_loss"

    return reason


def _first_float(*values, default=None):
    for value in values:
        try:
            if value is not None and value != "":
                return float(value)
        except Exception:
            continue
    return default


def _round_float_or_none(value, ndigits: int = 8):
    try:
        if value is None or value == "":
            return None
        value = float(value)
        if not math.isfinite(value):
            return None
        return round(value, ndigits)
    except Exception:
        return None


def _feature_first_float(features: dict, suffix: str, default=None):
    for prefix in ("exchange_close", "stale_close", "manual_close"):
        value = _first_float(features.get(f"{prefix}_{suffix}"))
        if value is not None:
            return value
    return default


def _build_execution_audit(pos: dict | None, side: str, features: dict | None,
                           pnl: float, entry_price=None, exit_price=None,
                           amount=None, gross_pnl=None, fee=None,
                           close_source=None, close_fills=None) -> dict:
    """Stable explicit execution fields for dataset analytics."""
    pos = pos if isinstance(pos, dict) else {}
    features = features if isinstance(features, dict) else {}
    side = str(side or pos.get("side") or "").upper()

    entry = _first_float(entry_price, pos.get("entry_price"), features.get("entry_price"))
    exit_px = _first_float(
        exit_price,
        features.get("exit_price"),
        _feature_first_float(features, "exit_price"),
    )
    qty = _first_float(
        amount,
        _feature_first_float(features, "amount"),
        pos.get("amount"),
    )
    leverage = _first_float(pos.get("leverage"), features.get("leverage"))

    entry_notional = entry * qty if entry and qty and entry > 0 and qty > 0 else None
    exit_notional = exit_px * qty if exit_px and qty and exit_px > 0 and qty > 0 else None
    margin_usd = entry_notional / leverage if entry_notional and leverage and leverage > 0 else None

    raw_gross = None
    if entry and exit_px and qty and entry > 0 and exit_px > 0 and qty > 0:
        raw_gross = (exit_px - entry) * qty if side == "LONG" else (entry - exit_px) * qty
    gross = _first_float(
        gross_pnl,
        _feature_first_float(features, "gross_pnl"),
        raw_gross,
    )
    fee_value = _first_float(fee, _feature_first_float(features, "fee"))
    fee_source = "exchange" if fee_value is not None else "estimated"
    if fee_value is None and entry and exit_px and qty and entry > 0 and exit_px > 0 and qty > 0:
        fee_value = estimate_roundtrip_fees(entry, exit_px, qty)

    source = close_source
    if not source:
        for prefix in ("exchange_close", "stale_close", "manual_close"):
            if features.get(f"{prefix}_source"):
                source = features.get(f"{prefix}_source")
                break
    fills = _first_float(close_fills, _feature_first_float(features, "fills"))

    return {
        "entry_price": _round_float_or_none(entry, 10),
        "exit_price": _round_float_or_none(exit_px, 10),
        "amount": _round_float_or_none(qty, 10),
        "entry_notional": _round_float_or_none(entry_notional, 8),
        "exit_notional": _round_float_or_none(exit_notional, 8),
        "notional_usd": _round_float_or_none(entry_notional, 8),
        "margin_usd": _round_float_or_none(margin_usd, 8),
        "leverage": _round_float_or_none(leverage, 4),
        "gross_pnl": _round_float_or_none(gross, 8),
        "fee": _round_float_or_none(fee_value, 8),
        "fee_source": fee_source if fee_value is not None else "unknown",
        "net_pnl": _round_float_or_none(pnl, 8),
        "source": str(source or ""),
        "fills": int(fills) if fills is not None and fills >= 0 else None,
    }


def _trade_score_bucket(features: dict | None, filters: dict | None, pos: dict | None) -> str:
    features = features if isinstance(features, dict) else {}
    filters = filters if isinstance(filters, dict) else {}
    pos = pos if isinstance(pos, dict) else {}
    score = _first_float(
        filters.get("amr_score"),
        filters.get("score"),
        pos.get("amr_score"),
        pos.get("score"),
        features.get("amr_score"),
        features.get("entry_score"),
        features.get("score"),
    )
    if score is None:
        return "unknown"
    if score < 70:
        return "<70"
    if score < 75:
        return "70-74"
    if score < 80:
        return "75-79"
    return "80+"


def _amr_feature_audit_from_filters(filters: dict | None, pos: dict | None = None) -> dict:
    filters = filters if isinstance(filters, dict) else {}
    pos = pos if isinstance(pos, dict) else {}
    audit = {
        "amr_regime": filters.get("amr_regime"),
        "amr_structure": filters.get("amr_structure"),
        "amr_score": filters.get("amr_score", pos.get("score")),
        "amr_rvol": filters.get("amr_rvol"),
        "amr_adx": filters.get("amr_adx"),
        "amr_recovery_mode": filters.get("amr_recovery_mode"),
        "amr_quiet_relax": filters.get("amr_quiet_relax"),
        "amr_entry_type": filters.get("amr_entry_type"),
        "amr_risk_pct": filters.get("amr_risk_pct"),
        "amr_risk_usd": filters.get("amr_risk_usd"),
        "amr_stop_pct": filters.get("amr_stop_pct"),
        "amr_risk_sized_margin": filters.get("amr_risk_sized_margin"),
        "amr_size_multiplier": filters.get("amr_size_multiplier"),
        "amr_trade_usd": filters.get("amr_trade_usd"),
        "amr_trade_usd_cap": filters.get("amr_trade_usd_cap"),
    }
    return {k: v for k, v in audit.items() if v is not None}


def _classify_stop_quality(exit_reason: str, pnl: float, pnl_r: float, hold_minutes: float) -> str:
    reason = _normalize_exit_reason(exit_reason)
    raw = str(exit_reason or "").lower()
    if "no_protection" in raw or "no-sl" in raw or "no sl" in raw:
        return "no_protection_issue"
    if reason not in {"stop_loss", "exchange_sl_tp", "max_loss", "hard_cap"}:
        return "not_stop_exit"
    if pnl >= 0:
        return "not_stop_exit"
    if pnl_r <= -1.35:
        return "too_wide_stop"
    if -0.75 < pnl_r < 0 and hold_minutes <= 45:
        return "liquidity_sweep"
    return "valid_stop"


def _classify_trailing_quality(exit_reason: str, pnl: float, pnl_r: float) -> str:
    if _normalize_exit_reason(exit_reason) not in {"trailing", "trailing_stop"}:
        return "no_trail"
    if pnl < 0:
        return "trail_too_late"
    if pnl_r < 0.4:
        return "trail_too_early"
    if pnl_r >= 0.8:
        return "trail_good"
    return "trail_ok"


def _build_post_trade_review(features: dict | None, filters: dict | None, pos: dict | None,
                             exit_reason: str, pnl: float, pnl_r: float,
                             hold_minutes: float) -> dict:
    score_bucket = _trade_score_bucket(features, filters, pos)
    stop_quality = _classify_stop_quality(exit_reason, pnl, pnl_r, hold_minutes)
    trailing_quality = _classify_trailing_quality(exit_reason, pnl, pnl_r)
    flags = []
    if stop_quality in {"liquidity_sweep", "too_wide_stop", "no_protection_issue"}:
        flags.append(stop_quality)
    if trailing_quality in {"trail_too_early", "trail_too_late"}:
        flags.append(trailing_quality)
    if score_bucket in {"<70", "70-74"}:
        flags.append("borderline_score")
    return {
        "score_bucket": score_bucket,
        "stop_quality": stop_quality,
        "trailing_quality": trailing_quality,
        "review_flags": flags,
    }


async def save_blocked_sample(symbol: str, side: str, blocked_by: list, score: int, threshold: int):
    """Log signals that passed score gate but were blocked by filters (type=blocked)."""
    features = build_features(symbol, side, current_regime, 0.0,
                              entry_score=score, score_threshold=threshold)
    sample = {
        "schema_version": 3,
        "ts": time.time(), "dt": datetime.now(timezone.utc).isoformat(),
        "symbol": symbol, "side": side,
        "regime": current_regime,
        "type": "blocked",
        "blocked_by": blocked_by,
        "score": score,
        "threshold": threshold,
        "features": features,
        "outcome": None,
        "pnl": None,
    }
    try:
        if aiofiles:
            async with aiofiles.open(NEAR_SIGNALS_FILE, "a", encoding="utf-8") as f:
                await f.write(json.dumps(sample, ensure_ascii=False) + "\n")
    except Exception as e:
        logger.error("Dataset blocked: %s", e)


_trade_dedup_cache: dict[str, float] = {}   # key → timestamp; prevents double-writes

async def save_trade_sample(symbol, side, features, outcome, pnl, exit_reason="", hold_minutes=0.0,
                            pnl_pct=0.0, pnl_r=0.0, entry_price=None, exit_price=None,
                            amount=None, gross_pnl=None, fee=None, close_source=None,
                            close_fills=None):
    global dataset_row_count
    # FIX-DUP: dedup guard — skip if same (symbol, side) was written <60s ago
    _dedup_key = f"{symbol}:{side}"
    _now = time.time()
    if _now - _trade_dedup_cache.get(_dedup_key, 0) < 60:
        logger.warning("⚠️ DEDUP skip %s %s (duplicate write within 60s)", symbol, side)
        return
    _trade_dedup_cache[_dedup_key] = _now
    # FIX-60: Extract filter metadata from position if available
    _pos = positions.get(symbol, {}) or _position_audit_cache.get(symbol, {})
    _filters = _pos.get("_filters", {})
    features = features if isinstance(features, dict) else {}
    if not _filters and isinstance(_pos.get("entry_features"), dict):
        features = _pos["entry_features"] | features
    if _filters:
        features = features | _amr_feature_audit_from_filters(_filters, _pos)
    _sym_base_st = symbol.split("/")[0].replace("1000", "").upper()
    _filters_applied = {
        "blacklisted": _sym_base_st in SYMBOL_BLACKLIST,
        "whitelisted": _sym_base_st in SYMBOL_WHITELIST,
        "hour_utc": _filters.get("hour_utc", datetime.now(timezone.utc).hour),
        "side_mult": _filters.get("side_mult", 1.0),
        "regime": _filters.get("regime", current_regime),
        "local_regime": _filters.get("local_regime", ""),
        "strategy": _filters.get("strategy", features.get("strategy", "base")),
        "strategy_version": _filters.get("strategy_version", features.get("strategy_version", "base_v8_3")),
        "amr_regime": _filters.get("amr_regime", features.get("amr_regime")),
        "amr_structure": _filters.get("amr_structure", features.get("amr_structure")),
        "amr_score": _filters.get("amr_score", features.get("amr_score", features.get("entry_score"))),
        "amr_rvol": _filters.get("amr_rvol", features.get("amr_rvol")),
        "amr_adx": _filters.get("amr_adx", features.get("amr_adx")),
        "amr_recovery_mode": _filters.get("amr_recovery_mode", features.get("amr_recovery_mode")),
        "amr_quiet_relax": _filters.get("amr_quiet_relax", features.get("amr_quiet_relax")),
        "amr_entry_type": _filters.get("amr_entry_type", features.get("amr_entry_type")),
        "amr_risk_pct": _filters.get("amr_risk_pct", features.get("amr_risk_pct")),
        "amr_risk_usd": _filters.get("amr_risk_usd", features.get("amr_risk_usd")),
        "amr_stop_pct": _filters.get("amr_stop_pct", features.get("amr_stop_pct")),
        "amr_risk_sized_margin": _filters.get("amr_risk_sized_margin", features.get("amr_risk_sized_margin")),
        "amr_size_multiplier": _filters.get("amr_size_multiplier", features.get("amr_size_multiplier")),
        "amr_trade_usd": _filters.get("amr_trade_usd", features.get("amr_trade_usd")),
        "amr_trade_usd_cap": _filters.get("amr_trade_usd_cap", features.get("amr_trade_usd_cap")),
    }
    _execution = _build_execution_audit(
        _pos, side, features, pnl,
        entry_price=entry_price,
        exit_price=exit_price,
        amount=amount,
        gross_pnl=gross_pnl,
        fee=fee,
        close_source=close_source,
        close_fills=close_fills,
    )
    _resolved_exit_reason = _resolve_exit_reason(exit_reason, _pos, _execution["exit_price"], pnl)
    _post_trade = _build_post_trade_review(
        features, _filters_applied, _pos, _resolved_exit_reason, pnl, pnl_r, hold_minutes
    )
    _entry_ts = float(_pos.get("timestamp") or _pos.get("entry_time") or 0.0)
    if _entry_ts <= 0.0:
        _entry_ts = time.time() - hold_minutes * 60.0
    _entry_dt = datetime.fromtimestamp(_entry_ts, timezone.utc).isoformat()
    _exit_ts = time.time()
    _exit_dt = datetime.now(timezone.utc).isoformat()
    _entry_score = features.get("amr_score", features.get("entry_score", 0))

    sample = {
        "schema_version": 5,
        "strategy": _filters.get("strategy", features.get("strategy", "base") if isinstance(features, dict) else "base"),
        "strategy_version": _filters.get("strategy_version", features.get("strategy_version", "base_v8_3") if isinstance(features, dict) else "base_v8_3"),
        "ts": _exit_ts, "dt": _exit_dt,
        "entry_time": _entry_ts,
        "entry_dt": _entry_dt,
        "exit_time": _exit_ts,
        "exit_dt": _exit_dt,
        "entry_score": _entry_score,
        "symbol": symbol, "side": side,
        "regime": current_regime,
        "type": "executed",
        "outcome": outcome,
        "target": 1 if outcome == "WIN" else 0,
        "pnl": round(pnl, 4),
        "exit_reason": _resolved_exit_reason,
        "raw_exit_reason": str(exit_reason or ""),
        "hold_minutes": round(hold_minutes, 2),
        "pnl_pct": round(pnl_pct, 6),
        "pnl_r": round(pnl_r, 6),
        "entry_price": _execution["entry_price"],
        "exit_price": _execution["exit_price"],
        "amount": _execution["amount"],
        "entry_notional": _execution["entry_notional"],
        "exit_notional": _execution["exit_notional"],
        "notional_usd": _execution["notional_usd"],
        "margin_usd": _execution["margin_usd"],
        "leverage": _execution["leverage"],
        "gross_pnl": _execution["gross_pnl"],
        "fee": _execution["fee"],
        "fee_source": _execution["fee_source"],
        "execution": _execution,
        "features": features,
        "score_bucket": _post_trade["score_bucket"],
        "stop_quality": _post_trade["stop_quality"],
        "trailing_quality": _post_trade["trailing_quality"],
        "post_trade_review": _post_trade,
        # FIX-60: filter audit trail
        "filters_applied": _filters_applied,
    }
    try:
        if dataset_row_count >= DATASET_MAX_ROWS:
            bak = DATASET_FILE + ".bak"
            if os.path.exists(bak):          os.remove(bak)
            if os.path.exists(DATASET_FILE): os.rename(DATASET_FILE, bak)
            dataset_row_count = 0
        if aiofiles:
            async with aiofiles.open(DATASET_FILE, "a", encoding="utf-8") as f:
                await f.write(json.dumps(sample, ensure_ascii=False) + "\n")
        dataset_row_count += 1
        _position_audit_cache.pop(symbol, None)
    except Exception as e:
        logger.error("Dataset: %s", e)


def build_features(symbol, side, trend, confidence, entry_score=0, score_threshold=0,
                   local_regime=None, entry_price=None, sl=None, tp=None) -> dict:
    d   = latest_indicators.get(symbol, {})
    htf = latest_indicators_htf.get(symbol, {})
    now_utc = datetime.now(timezone.utc)
    atr     = float(d.get("atr", 0) or 0)
    atr_avg = float(d.get("atr_avg", 0) or 0)
    vwap    = float(d.get("vwap", 0) or 0)
    price   = float(entry_price or d.get("price", 0) or 0)

    sl_atr_dist = 0.0
    tp_atr_dist = 0.0
    rr_ratio = 0.0
    if atr > 0 and entry_price and sl and tp:
        if side == "LONG":
            sl_atr_dist = max((entry_price - sl) / atr, 0.0)
            tp_atr_dist = max((tp - entry_price) / atr, 0.0)
        else:
            sl_atr_dist = max((sl - entry_price) / atr, 0.0)
            tp_atr_dist = max((entry_price - tp) / atr, 0.0)
        if sl_atr_dist > 0:
            rr_ratio = tp_atr_dist / sl_atr_dist

    # FIX-63: real atr_std from calculate_indicators (not approximation)
    atr_std     = float(d.get("atr_std", atr_avg * 0.3))
    atr_zscore  = round((atr - atr_avg) / atr_std, 4) if atr_std > 0 else 0.0
    # FIX-63: rsi_prev from calculate_indicators
    rsi_prev    = float(d.get("rsi_prev", d.get("rsi", 0) or 0))
    rsi_delta   = round(float(d.get("rsi", 0) or 0) - rsi_prev, 4)  # RSI momentum

    # Dynamic Order Flow & Macro Context integration (v3.5)
    import sys
    amr_mod = sys.modules.get("trading_bot_v9_amr")
    ws_state = getattr(amr_mod, "_ws_market_state", None) if amr_mod else None
    cvd_val = 0.0
    cvd_div = None
    macro_regime = "UNKNOWN"
    bb_upper, bb_middle, bb_lower = 0.0, 0.0, 0.0
    if ws_state:
        c_5m = ws_state.get_candles_with_live(symbol, "5m")
        if c_5m:
            cvd_val = float(c_5m[-1].get("cvd", 0.0))
            if len(c_5m) >= 20:
                import numpy as np
                import talib
                closes_5m = np.array([float(c["close"]) for c in c_5m], dtype=float)
                bb_u, bb_m, bb_l = talib.BBANDS(closes_5m, timeperiod=20, nbdevup=2.0, nbdevdn=2.0, matype=0)
                if bb_u is not None and not np.isnan(bb_u[-1]):
                    bb_upper = float(bb_u[-1])
                    bb_middle = float(bb_m[-1])
                    bb_lower = float(bb_l[-1])
    if amr_mod:
        get_div = getattr(amr_mod, "_amr_detect_cvd_divergence", None)
        if get_div:
            cvd_div = get_div(symbol, "5m")
        get_det = getattr(amr_mod, "_get_detector", None)
        if get_det:
            d_1h = get_det(symbol, "1h")
            if d_1h:
                macro_regime = d_1h.last_regime
    structure_val = d.get("pa", {}).get("structure", d.get("structure", "NONE"))

    return {
        # ── Regime context ────────────────────────────────────────────────────
        "local_regime": local_regime or trend,
        "macro_regime": macro_regime,
        "adx":          round(d.get("adx", 0.0), 2),
        "structure":    structure_val,
        # ── Price-action signals ──────────────────────────────────────────────
        "rsi":          round(d.get("rsi", 0), 2),
        "rsi_prev":     rsi_prev,                    # FIX-63: RSI previous candle
        "rsi_delta":    rsi_delta,                   # FIX-63: RSI momentum direction
        "rsi_htf":      round(htf.get("rsi", 0), 2),
        "macd_hist":    round(d.get("macd_hist", 0), 6),
        # ── Volatility & Bollinger Bands ──────────────────────────────────────
        "atr":          round(atr, 6),
        "atr_ratio":    round(atr / atr_avg, 4) if atr_avg > 0 else 1.0,
        "atr_zscore":   atr_zscore,                  # FIX-63: real std
        "rvol":         round(d.get("rvol", 0), 4),
        "bb_upper":     round(bb_upper, 4),
        "bb_middle":    round(bb_middle, 4),
        "bb_lower":     round(bb_lower, 4),
        # ── VWAP ─────────────────────────────────────────────────────────────
        "above_vwap":   int(bool(d.get("above_vwap", False))),
        "dist_vwap":    round((price - vwap) / vwap, 6) if vwap > 0 else 0.0,
        "abs_dist_vwap": round(abs(price - vwap) / vwap, 6) if vwap > 0 else 0.0,
        # ── Microstructure / Order Flow ──────────────────────────────────────
        "ob_imbalance": round(orderbook_cache.get(symbol, 1.0), 4),
        "obi":          round(obi_cache.get(symbol, 0.0), 4),
        "cvd":          round(cvd_val, 2),
        "cvd_div":      cvd_div,
        "funding":      round(funding_cache.get(symbol, 0), 8),
        "tick_delta":   round(_get_tick_delta(symbol), 4),
        "aggression":   round(d.get("aggression_ratio", 0.5), 4),
        # ── Time ─────────────────────────────────────────────────────────────
        "hour_utc":     now_utc.hour,
        "dow_utc":      now_utc.weekday(),
        # ── Price-action structure ────────────────────────────────────────────
        "pa_sweep_long":  int(bool(d.get("pa", {}).get("sweep_long", False))),
        "pa_sweep_short": int(bool(d.get("pa", {}).get("sweep_short", False))),
        "pa_bos_long":    int(bool(d.get("pa", {}).get("bos_long", False))),
        "pa_bos_short":   int(bool(d.get("pa", {}).get("bos_short", False))),
        "pa_bias":        d.get("pa", {}).get("pa_bias", "NEUTRAL"),
    }


async def ml_update_task():
    while True:
        await asyncio.sleep(max(10, ML_UPDATE_INTERVAL))
        try:
            if not os.path.exists(MODEL_FILE):
                continue
            mtime = os.path.getmtime(MODEL_FILE)
            if mtime > _ml_model_mtime + 1e-6:
                if load_ml_model():
                    logger.info("🧠 ML hot-reload complete (model file updated)")
        except Exception as e:
            logger.debug("ml_update_task: %s", e)


# === IMPROVEMENT: AI Entry Scoring System ===
def compute_entry_score(d: dict, htf: dict, delta: float, side: str) -> Tuple[int, List[str]]:
    """
    Quantitative scoring for entry quality.
    Returns (score: int, reasons: List[str]).
    Positive score = signal quality. Higher = better entry.

    Score components (LONG bias shown; SHORT uses mirrored logic):
      RSI:        +25 if 70-78, +10 if 65-70, -20 if >82
      Delta:      +25 if 0.35-0.75, -15 if >0.85
      RVOL:       +20 if >1.2, -10 if <0.8
      Aggression: +15 if 0.55-0.85, -10 if >0.95
      HTF RSI:    +15 if >65
    """
    score = 0
    reasons: List[str] = []

    try:
        rsi       = d.get("rsi", 50.0)
        rvol      = d.get("rvol", 1.0)
        agg       = d.get("aggression_ratio", 0.5)
        htf_rsi   = htf.get("rsi", 50.0) if _htf_is_valid(htf) else 50.0
        w_rsi     = _dyn_weights.get("RSI",   1.0)
        w_delta   = _dyn_weights.get("DELTA", 1.0)
        w_htf     = _dyn_weights.get("HTF",   1.0)

        if side == "LONG":
            # RSI scoring for LONG
            if 70 <= rsi <= 78:
                v = int(25 * w_rsi); score += v; reasons.append(f"RSI_LONG_SWEET({rsi:.1f})+{v}")
            elif 65 <= rsi < 70:
                v = int(10 * w_rsi); score += v; reasons.append(f"RSI_LONG_OK({rsi:.1f})+{v}")
            elif 40 <= rsi <= 55:
                v = int(10 * w_rsi); score += v; reasons.append(f"RSI_LONG_SIDEWAYS({rsi:.1f})+{v}")
            elif rsi > 82:
                score -= 20; reasons.append(f"RSI_LONG_OB({rsi:.1f})-20")

            # Delta scoring for LONG — context-aware:
            # RSI<48 = reversal entry: bearish delta means sellers exhausted → good signal
            # RSI>=48 = momentum/trend: bullish delta confirms direction
            if rsi < 48:  # reversal mode (most LONGs enter here)
                if -0.75 <= delta <= -0.1:
                    v = int(20 * w_delta); score += v; reasons.append(f"DELTA_REVERSAL({delta:.2f})+{v}")
                elif delta < -0.75:
                    v = int(10 * w_delta); score += v; reasons.append(f"DELTA_REVERSAL_STRONG({delta:.2f})+{v}")
                elif delta > 0.5:
                    score -= 15; reasons.append(f"DELTA_FOMO_REVERSAL({delta:.2f})-15")
                elif 0.25 <= delta <= 0.5:
                    score -= 8; reasons.append(f"DELTA_MILD_FOMO({delta:.2f})-8")
            else:  # momentum/trend LONG (RSI 48+)
                if 0.35 <= delta <= 0.75:
                    v = int(25 * w_delta); score += v; reasons.append(f"DELTA_LONG_SWEET({delta:.2f})+{v}")
                elif delta > 0.75:
                    v = int(10 * w_delta); score += v; reasons.append(f"DELTA_LONG_STRONG({delta:.2f})+{v}")
                elif delta < -0.3:
                    score -= 15; reasons.append(f"DELTA_LONG_BEAR({delta:.2f})-15")

            # HTF RSI for LONG — boost if bullish, penalty if bearish/neutral
            if htf_rsi > 65:
                v = int(15 * w_htf); score += v; reasons.append(f"HTF_RSI_LONG({htf_rsi:.1f})+{v}")
            elif htf_rsi >= 55:
                v = int(8 * w_htf); score += v; reasons.append(f"HTF_RSI_NEUTRAL({htf_rsi:.1f})+{v}")
            elif htf_rsi < 44:
                v = int(20 * w_htf); score -= v; reasons.append(f"HTF_RSI_BEARISH({htf_rsi:.1f})-{v}")
            elif htf_rsi < 50:
                v = int(10 * w_htf); score -= v; reasons.append(f"HTF_RSI_WEAK({htf_rsi:.1f})-{v}")

        else:  # SHORT
            # RSI scoring for SHORT
            if 22 <= rsi <= 30:
                v = int(25 * w_rsi); score += v; reasons.append(f"RSI_SHORT_SWEET({rsi:.1f})+{v}")
            elif 30 < rsi <= 35:
                v = int(10 * w_rsi); score += v; reasons.append(f"RSI_SHORT_OK({rsi:.1f})+{v}")
            elif 45 <= rsi <= 65:
                v = int(10 * w_rsi); score += v; reasons.append(f"RSI_SHORT_SIDEWAYS({rsi:.1f})+{v}")
            elif rsi < 18:
                score -= 20; reasons.append(f"RSI_SHORT_OS({rsi:.1f})-20")

            # Delta scoring for SHORT
            if -0.75 <= delta <= -0.35:
                v = int(25 * w_delta); score += v; reasons.append(f"DELTA_SHORT_SWEET({delta:.2f})+{v}")
            elif delta < -0.75:
                v = int(10 * w_delta); score += v; reasons.append(f"DELTA_SHORT_STRONG({delta:.2f})+{v}")
            elif delta > 0.3:
                score -= 15; reasons.append(f"DELTA_SHORT_BULL({delta:.2f})-15")

            # HTF RSI for SHORT
            if htf_rsi < 35:
                v = int(15 * w_htf); score += v; reasons.append(f"HTF_RSI_SHORT({htf_rsi:.1f})+{v}")

        # RVOL — same logic for both sides
        # Note: RVOL_LOW penalty removed — hard block is already in RvolFilter (rvol<0.5)
        if rvol > 1.2:
            score += int(20 * _dyn_weights.get("RVOL", 1.0))
            reasons.append(f"RVOL_OK({rvol:.2f})+{int(20*_dyn_weights.get('RVOL',1.0))}")

        # Aggression removed from scoring — duplicates delta signal

        # MACD direction — sign only (not magnitude). Momentum alignment check.
        # IMPROVE-8: now weighted via _dyn_weights["MACD"]
        macd = d.get("macd_hist", 0.0)
        w_macd = _dyn_weights.get("MACD", 1.0)
        if side == "LONG":
            if macd > 0:
                v = int(10 * w_macd); score += v; reasons.append(f"MACD_ALIGN_LONG+{v}")
            elif macd < 0:
                v = int(10 * w_macd); score -= v; reasons.append(f"MACD_COUNTER_LONG-{v}")
        else:  # SHORT
            if macd < 0:
                v = int(10 * w_macd); score += v; reasons.append(f"MACD_ALIGN_SHORT+{v}")
            elif macd > 0:
                v = int(10 * w_macd); score -= v; reasons.append(f"MACD_COUNTER_SHORT-{v}")

        # EMA50 trend alignment — price position relative to EMA50
        # IMPROVE-8: now weighted via _dyn_weights["EMA50"]
        ema50 = d.get("ema50", 0.0)
        price = d.get("price", 0.0)
        w_ema = _dyn_weights.get("EMA50", 1.0)
        if ema50 > 0 and price > 0:
            if side == "LONG":
                if price > ema50:
                    v = int(10 * w_ema); score += v; reasons.append(f"EMA50_ABOVE+{v}")
                else:
                    v = int(10 * w_ema); score -= v; reasons.append(f"EMA50_BELOW-{v}")
            else:  # SHORT
                if price < ema50:
                    v = int(10 * w_ema); score += v; reasons.append(f"EMA50_BELOW+{v}")
                else:
                    v = int(10 * w_ema); score -= v; reasons.append(f"EMA50_ABOVE-{v}")

        # Price Action (BOS / Liquidity Sweep)
        # IMPROVE-8: now weighted via _dyn_weights["PA"]
        pa = d.get("pa", {})
        w_pa = _dyn_weights.get("PA", 1.0)
        if pa:
            if side == "LONG":
                if pa.get("sweep_long"):
                    v = int(50 * w_pa); score += v; reasons.append(f"PA_SWEEP_LONG+{v}")
                elif pa.get("bos_long"):
                    # MM Trap logic: Breakout without a sweep is likely a trap
                    v = int(20 * w_pa); score -= v; reasons.append(f"MM_TRAP_BOS_LONG-{v}")
                if pa.get("pa_bias") == "SHORT":
                    v = int(20 * w_pa); score -= v; reasons.append(f"PA_BIAS_AGAINST_LONG-{v}")
            else:  # SHORT
                if pa.get("sweep_short"):
                    v = int(50 * w_pa); score += v; reasons.append(f"PA_SWEEP_SHORT+{v}")
                elif pa.get("bos_short"):
                    # MM Trap logic: Breakout without a sweep is likely a trap
                    v = int(20 * w_pa); score -= v; reasons.append(f"MM_TRAP_BOS_SHORT-{v}")
                if pa.get("pa_bias") == "LONG":
                    v = int(20 * w_pa); score -= v; reasons.append(f"PA_BIAS_AGAINST_SHORT-{v}")

    except Exception as e:
        logger.error("compute_entry_score error: %s", e)

    return score, reasons


# === IMPROVEMENT: Local Market Regime Detection ===
def detect_local_regime(d: dict, htf: dict, delta: float) -> str:
    """
    Fast local regime detection based on current indicator state.
    Independent from Ollama AI regime — runs synchronously on every scan.

    v2: комбинация RSI + MACD + aggression + delta + HTF (не только RSI)

    Returns: 'STRONG_BULLISH' | 'BULLISH' | 'STRONG_BEARISH' | 'BEARISH' | 'CHOP' | 'NORMAL'
    """
    try:
        rsi     = d.get("rsi", 50.0)
        rvol    = d.get("rvol", 1.0)
        macd    = d.get("macd_hist", 0.0)
        agg     = d.get("aggression_ratio", 0.5)
        htf_valid = _htf_is_valid(htf)
        htf_rsi   = htf.get("rsi", 50.0) if htf_valid else 50.0
        htf_macd  = htf.get("macd_hist", 0.0) if htf_valid else 0.0

        # STRONG_BULLISH: RSI обоих TF высокий + MACD вверх + агрессивная покупка + объём
        strong_bull = (
            rsi > LOCAL_REGIME_STRONG_TREND_RSI
            and htf_rsi > 60
            and macd > 0
            and htf_macd > 0
            and agg > 0.55
            and delta > 0.2
            and rvol > 1.2
        )
        if strong_bull:
            return "STRONG_BULLISH"

        # STRONG_BEARISH: зеркально
        strong_bear = (
            rsi < (100 - LOCAL_REGIME_STRONG_TREND_RSI)
            and htf_rsi < 40
            and macd < 0
            and htf_macd < 0
            and agg < 0.45
            and delta < -0.2
            and rvol > 1.2
        )
        if strong_bear:
            return "STRONG_BEARISH"

        # BULLISH: RSI + MACD растут + нет медвежьего давления
        bull = (
            rsi > 55
            and htf_rsi > 50
            and (macd > 0 or delta > 0.2)
        )
        if bull:
            return "BULLISH"

        # BEARISH: зеркально
        bear = (
            rsi < 45
            and htf_rsi < 50
            and (macd < 0 or delta < -0.2)
        )
        if bear:
            return "BEARISH"

        # CHOP: низкий объём и нет направленного потока
        if rvol < LOCAL_REGIME_CHOP_RVOL and abs(delta) < LOCAL_REGIME_CHOP_DELTA:
            return "CHOP"

        # Backward compat: прежнее поведение STRONG_TREND для ML-маппинга
        if rsi > LOCAL_REGIME_STRONG_TREND_RSI and htf_rsi > LOCAL_REGIME_STRONG_TREND_RSI:
            return "STRONG_TREND"
        if rsi < (100 - LOCAL_REGIME_STRONG_TREND_RSI) and htf_rsi < (100 - LOCAL_REGIME_STRONG_TREND_RSI):
            return "STRONG_TREND"

        return "NORMAL"

    except Exception as e:
        logger.error("detect_local_regime error: %s", e)
        return "NORMAL"


# ==================== RISK MANAGER ====================
class RiskManager:
    def drawdown_ok(self) -> bool:
        # FIX-49: в TRAINING_MODE drawdown не блокирует — нам нужны данные
        # Block new trades only if drawdown from session peak exceeds DAILY_LOSS_LIMIT.
        # Using DAILY_LOSS_LIMIT directly (not ×0.20) to avoid blocking after
        # any small retracement from intra-session highs.
        if TRAINING_MODE:
            return True
        if session_peak_equity <= 0:
            return True
        drawdown = session_peak_equity - daily_pnl
        if drawdown <= 0:
            return True  # новый пик — всё ок
        return drawdown <= DAILY_LOSS_LIMIT

    def direction_ok(self, side: str) -> bool:
        limit = MAX_SAME_DIRECTION
        if current_regime in ("STRONG_BULLISH", "BULLISH"):
            limit = min(MAX_OPEN_POSITIONS, MAX_SAME_DIRECTION + 2) if side == "LONG" else max(1, MAX_SAME_DIRECTION - 2)
        elif current_regime in ("STRONG_BEARISH", "BEARISH"):
            limit = min(MAX_OPEN_POSITIONS, MAX_SAME_DIRECTION + 2) if side == "SHORT" else max(1, MAX_SAME_DIRECTION - 2)
            
        return (
            sum(1 for p in positions.values() if p.get("side") == side)
            < limit
        )

    def correlated(self, symbol: str) -> bool:
        for g in CORRELATION_GROUPS:
            if symbol in g and any(s in positions for s in g if s != symbol):
                return True
        return False

    def leverage(self, data: dict) -> int:
        # FIX-46: BTC всегда на пониженном плече
        if data.get("_symbol") == "BTC/USDT:USDT":
            return BTC_LEVERAGE
        if data["price"] > 0 and (data["atr"] / data["price"]) > 0.015 * HIGH_VOLATILITY_MULT:
            return LOW_LEVERAGE
        return LEVERAGE

    def size(self, data: dict, conf: float, regime_mult: float = 1.0) -> float:
        # FIX-46: BTC всегда фиксированный размер $50
        if data.get("_symbol") == "BTC/USDT:USDT":
            return BTC_TRADE_USD
        try:
            st = journal.stats()
            if st["trades"] < 20:
                atr_pct = data.get("atr", 0) / data.get("price", 1) if data.get("price", 0) > 0 else 0.02
                v = 0.6 if atr_pct > 0.03 else (0.85 if atr_pct > 0.015 else 1.0)
                base = max(TRADE_USD_MIN, min(TRADE_USD_MAX,
                           TRADE_USD_BASE * v * max(conf, 0.5)))
            else:
                p, b = st["winrate"], min(st["profit_factor"], 4.0)
                k = max(0.0, (p * b - (1.0 - p)) / b) * KELLY_FRACTION
                base = max(TRADE_USD_MIN, min(TRADE_USD_MAX,
                           TRADE_USD_BASE * k * (1.0 + conf * 0.5)))
            # === IMPROVEMENT: apply local regime size multiplier ===
            return max(TRADE_USD_MIN, min(TRADE_USD_MAX, base * regime_mult))
        except Exception as e:
            logger.error("RiskManager.size error: %s", e)
            return TRADE_USD_MIN

    def confidence(self, data: dict, trend: str, symbol: str = "") -> float:
        s = 0.0
        rvol = data.get("rvol", 1.0)
        if   rvol > 2.0: s += 0.20
        elif rvol > 1.5: s += 0.14
        elif rvol > 1.3: s += 0.08

        # FIX-44: RSI отклонение от 50 — WIN avg RSI=48.7, LOSS avg RSI=52.0
        # Используем умеренное отклонение (не экстремальные значения)
        rsi_dev = abs(data["rsi"] - 50) / 50
        if rsi_dev < 0.5:   # RSI между 25-75 — нормальный диапазон
            s += 0.20 * rsi_dev
        else:               # RSI экстремальный (>75 или <25) — снижаем вес
            s += 0.10 * rsi_dev

        # MACD removed — lags delta, adds noise
        # ob_imbalance removed — too noisy, jumps every second
        if trend in ("STRONG_BULLISH", "STRONG_BEARISH"): s += 0.20
        elif trend in ("BULLISH", "BEARISH"):              s += 0.12
        if   data["atr"] > data["atr_avg"] * 1.3: s += 0.10
        elif data["atr"] > data["atr_avg"]:        s += 0.05

        if TRAINING_MODE:
            s = max(s, 0.40)
        return min(s, 1.0)

    def regime_sl_tp(self, trend: str, rvol: float = 1.0, local_regime: str = "NORMAL") -> Tuple[float, float]:
        sl_m = REGIME_SL_MULT.get(trend, ATR_SL_MULT)
        tp_m = REGIME_TP_MULT.get(trend, ATR_TP_MULT)
        # rvol > 1.5 → объём подтверждает движение → шире TP (WR=60% в датасете при rvol>1.5)
        if rvol > 1.5:
            tp_m = round(tp_m * 1.3, 1)
        elif rvol < 0.7:
            tp_m = round(tp_m * 0.85, 1)  # слабый объём → меньше следования
        # local_regime коррекция
        if local_regime == "CHOP":
            sl_m = round(sl_m * 0.9, 1)   # чоп — быстрее резать убыток
            tp_m = round(tp_m * 0.8, 1)   # меньше follow-through
        elif local_regime == "STRONG_TREND":
            tp_m = round(tp_m * 1.2, 1)   # тренд — давать идти
        return sl_m, tp_m


risk_manager = RiskManager()


# ==================== SIGNAL FILTERS ====================
@dataclass
class FilterResult:
    block:  bool  = False
    boost:  float = 0.0
    reason: str   = ""


class BaseFilter(ABC):
    @abstractmethod
    def check(self, symbol: str, side: str, data: dict) -> FilterResult:
        pass


class FundingFilter(BaseFilter):
    def check(self, symbol, side, data):
        if not funding_allows_trade(symbol, side):
            return FilterResult(block=True,
                                reason=f"Funding={funding_cache.get(symbol, 0):.5f}")
        return FilterResult()


class MMTrapFilter(BaseFilter):
    def check(self, symbol, side, data):
        if detect_mm_trap(symbol, data):
            return FilterResult(block=True,
                                reason=f"MM Trap imb={orderbook_cache.get(symbol, 0):.2f}")
        return FilterResult()


class OrderBookFilter(BaseFilter):
    def check(self, symbol, side, data):
        # OrderBook Filter block yields too many false positives since OB jumps constantly. 
        # Making it just a boost modifier or turning it off from blocking.
        bias = get_orderbook_bias(symbol)
        if side == "LONG" and bias == "BULLISH":
            return FilterResult(boost=0.05, reason="OB bullish")
        if side == "SHORT" and bias == "BEARISH":
            return FilterResult(boost=0.05, reason="OB bearish")
        return FilterResult()


class MarkPricePremiumFilter(BaseFilter):
    def check(self, symbol, side, data):
        m, p = markprice_cache.get(symbol), data["price"]
        if m and p > 0:
            prem = abs((m - p) / p)
            if prem > MARKPRICE_MAX_PREMIUM:
                return FilterResult(block=True, reason=f"MarkPrem={prem:.4f}")
        return FilterResult()


class DeltaFilter(BaseFilter):
    def check(self, symbol, side, data):
        d = _get_tick_delta(symbol)
        if TRAINING_MODE:
            if side == "LONG"  and d > DELTA_BULL_BOOST:
                return FilterResult(boost=0.06, reason=f"Δ={d:+.2f}↑")
            if side == "SHORT" and d < DELTA_BEAR_BOOST:
                return FilterResult(boost=0.06, reason=f"Δ={d:+.2f}↓")
            return FilterResult()
        if side == "LONG"  and d < DELTA_BEAR_BLOCK:
            return FilterResult(block=True, reason=f"Δ={d:+.2f} bear")
        if side == "SHORT" and d > DELTA_BULL_BLOCK:
            return FilterResult(block=True, reason=f"Δ={d:+.2f} bull")
        if side == "LONG"  and d > DELTA_BULL_BOOST:
            return FilterResult(boost=0.06, reason=f"Δ={d:+.2f}↑")
        if side == "SHORT" and d < DELTA_BEAR_BOOST:
            return FilterResult(boost=0.06, reason=f"Δ={d:+.2f}↓")
        return FilterResult()


class OIFilter(BaseFilter):
    def check(self, symbol, side, data):
        sig = get_oi_signal(symbol)
        if sig == "WEAK" and not TRAINING_MODE:
            return FilterResult(block=True, reason="OI weak")
        if sig == "TREND":
            return FilterResult(boost=0.08, reason="OI↑")
        return FilterResult()


class POCFilter(BaseFilter):
    def check(self, symbol, side, data):
        if TRAINING_MODE:
            return FilterResult()
        poc, price = data.get("poc", 0), data["price"]
        if poc and poc > 0:
            if side == "LONG"  and price > poc * (1 + VP_POC_BUFFER):
                return FilterResult(boost=-0.08, reason="Above POC")
            if side == "SHORT" and price < poc * (1 - VP_POC_BUFFER):
                return FilterResult(boost=-0.08, reason="Below POC")
        return FilterResult()


class AggressionFilter(BaseFilter):
    def check(self, symbol, side, data):
        # Aggression hard-block removed — too noisy, duplicates delta.
        # Still update cache for ML dataset logging.
        r = data.get("aggression_ratio", 0.5)
        aggression_cache[symbol] = {"ratio": r}
        return FilterResult()


class LiquidityWallFilter(BaseFilter):
    def check(self, symbol, side, data):
        if TRAINING_MODE:
            return FilterResult()
        walls, price = liquidity_walls_cache.get(symbol, {}), data["price"]
        if side == "LONG" and walls.get("ask_wall"):
            if 0 < (walls["ask_wall"] - price) / price < WALL_BLOCK_DIST:
                return FilterResult(block=True, reason="Ask wall")
        if side == "SHORT" and walls.get("bid_wall"):
            if 0 < (price - walls["bid_wall"]) / price < WALL_BLOCK_DIST:
                return FilterResult(block=True, reason="Bid wall")
        return FilterResult()


class PredictiveLiquidityFilter(BaseFilter):
    def check(self, symbol, side, data):
        # Отключаем жёсткий блок Liq zone, так как он не даёт боту нормально входить на пробоях.
        return FilterResult()


class RvolFilter(BaseFilter):
    """FIX-44: RVOL минимальный порог.
    Анализ 201 сделки: WIN avg RVOL=1.88, LOSS avg RVOL=1.21.
    rvol>0.5 → WR 40.9%; rvol<0.5 → WR ~29%. Блокируем слабые входы.
    """
    def check(self, symbol, side, data):
        rvol = data.get("rvol", 1.0)
        if rvol < RVOL_MIN_THRESHOLD:
            return FilterResult(block=True, reason=f"RVOL={rvol:.2f}<{RVOL_MIN_THRESHOLD}")
        if rvol > 2.0:
            return FilterResult(boost=0.08, reason=f"RVOL={rvol:.2f}↑↑")
        if rvol > 1.5:
            return FilterResult(boost=0.04, reason=f"RVOL={rvol:.2f}↑")
        return FilterResult()


class MarketStructureFilter(BaseFilter):
    def check(self, symbol, side, data):
        ms = analyze_market_structure(symbol, data).get("trend", "")
        if side == "LONG"  and ms == "UPTREND":
            return FilterResult(boost=MS_STRUCTURE_BOOST, reason="MS↑")
        if side == "SHORT" and ms == "DOWNTREND":
            return FilterResult(boost=MS_STRUCTURE_BOOST, reason="MS↓")
        return FilterResult()


class StopHuntFilter(BaseFilter):
    def check(self, symbol, side, data):
        if detect_stop_hunt(symbol, data, side):
            return FilterResult(boost=STOP_HUNT_CONFIDENCE, reason="StopHunt")
        return FilterResult()


class SweepContFilter(BaseFilter):
    def check(self, symbol, side, data):
        if detect_sweep_cont(symbol, data, side):
            return FilterResult(boost=SWEEP_CONT_BOOST, reason="Sweep")
        return FilterResult()


class LiqBoostFilter(BaseFilter):
    def check(self, symbol, side, data):
        sig = get_liquidation_signal(symbol)
        return (
            FilterResult(boost=0.07, reason=f"Liq {sig}")
            if sig == side else FilterResult()
        )


class HTFFilter(BaseFilter):
    def check(self, symbol, side, data):
        htf = latest_indicators_htf.get(symbol)
        if not _htf_is_valid(htf):
            return FilterResult()
        if side == "LONG"  and not htf_confirms_long(htf):
            return FilterResult(block=True,
                                reason=f"HTF no LONG rsi={htf['rsi']:.1f}")
        if side == "SHORT" and not htf_confirms_short(htf):
            return FilterResult(block=True,
                                reason=f"HTF no SHORT rsi={htf['rsi']:.1f}")
        # FIX-53: MACD alignment is a boost (not a hard block)
        macd = htf.get("macd_hist", 0)
        if (side == "LONG" and macd > 0) or (side == "SHORT" and macd < 0):
            return FilterResult(boost=0.08, reason="HTF✓✓(MACD)")
        return FilterResult(boost=0.05, reason="HTF✓")


class SignalEngine:
    _filters: List[BaseFilter] = [
        FundingFilter(), MMTrapFilter(), MarkPricePremiumFilter(),
        RvolFilter(),                                               # FIX-44: RVOL порог
        DeltaFilter(), OIFilter(), AggressionFilter(),
        OrderBookFilter(), POCFilter(),
        LiquidityWallFilter(), PredictiveLiquidityFilter(),
        MarketStructureFilter(), StopHuntFilter(), SweepContFilter(),
        LiqBoostFilter(), HTFFilter(),
    ]

    def evaluate(
        self, symbol, side, data
    ) -> Tuple[bool, float, List[str], List[str]]:
        blocks, boosts_info, boost = [], [], 0.0
        for f in self._filters:
            r = f.check(symbol, side, data)
            if r.block:     blocks.append(r.reason)
            if r.boost > 0: boost += r.boost; boosts_info.append(r.reason)
        return (len(blocks) == 0), boost, blocks, boosts_info


signal_engine = SignalEngine()


# ==================== NEWS / AI REGIME ====================
# AlternativeME Fear & Greed Index — free, no API key required.
# Returns a market-wide sentiment score used for all symbols.
ALTERNATIVE_ME_URL = "https://api.alternative.me/fng/?limit=1"
_fear_greed_cache: tuple = (0.0, 0.0)   # (timestamp, sentiment_value)

async def get_news_sentiment(session, symbol: str) -> float:
    """Return market sentiment in range -1..+1 using AlternativeME Fear & Greed Index."""
    global _fear_greed_cache
    ts, value = _fear_greed_cache
    if time.time() - ts < NEWS_CACHE_TTL:
        return value
    try:
        async with session.get(
            ALTERNATIVE_ME_URL,
            timeout=aiohttp.ClientTimeout(total=10),
        ) as resp:
            data  = await resp.json(content_type=None)
            fng   = int(data["data"][0]["value"])
            # Convert 0-100 → -1..+1  (50=neutral, 100=extreme greed=+1, 0=extreme fear=-1)
            sentiment = (fng - 50) / 50.0
            _fear_greed_cache = (time.time(), sentiment)
            news_cache[symbol] = (time.time(), sentiment)
            return sentiment
    except Exception:
        return 0.0


def _eth_btc_trend() -> str:
    btc = ohlcv_cache.get("BTC/USDT:USDT", [])
    eth = ohlcv_cache.get("ETH/USDT:USDT", [])
    n   = 10
    if len(btc) < n or len(eth) < n:
        return "unknown"
    bc     = [float(c[4]) for c in btc[-n:]]
    ec     = [float(c[4]) for c in eth[-n:]]
    ratios = [e / b for e, b in zip(ec, bc) if b > 0]
    if len(ratios) < 4:
        return "unknown"
    mid = len(ratios) // 2
    f   = sum(ratios[:mid]) / mid
    l   = sum(ratios[mid:]) / (len(ratios) - mid)
    return "rising" if l > f * 1.002 else ("falling" if l < f * 0.998 else "flat")


def _indicator_regime() -> str:
    """
    Определяет режим рынка на основе индикаторов BTC/ETH.
    Используется как fallback если Ollama возвращает SIDEWAYS при явном тренде.
    """
    eth = latest_indicators.get("ETH/USDT:USDT", {})
    btc = latest_indicators.get("BTC/USDT:USDT", {})
    if not eth.get("price") or not btc.get("price"):
        return "SIDEWAYS"

    eth_rsi  = eth.get("rsi", 50)
    btc_rsi  = btc.get("rsi", 50)
    eth_macd = eth.get("macd_hist", 0)
    btc_macd = btc.get("macd_hist", 0)
    avg_rsi  = (eth_rsi + btc_rsi) / 2

    both_macd_bear = eth_macd < 0 and btc_macd < 0
    both_macd_bull = eth_macd > 0 and btc_macd > 0
    one_macd_bull  = eth_macd > 0 or btc_macd > 0
    one_macd_bear  = eth_macd < 0 or btc_macd < 0

    if avg_rsi < 25 and both_macd_bear:
        return "STRONG_BEARISH"
    if avg_rsi < 38 and both_macd_bear:
        return "BEARISH"
    # STRONG_BULLISH: RSI > 70 + both MACD confirm, or RSI > 78 alone (extreme pump, MACD lags)
    if avg_rsi > 70 and both_macd_bull:
        return "STRONG_BULLISH"
    if avg_rsi > 78 and one_macd_bull:
        return "STRONG_BULLISH"
    # BULLISH: RSI > 58 + both confirm, or RSI > 65 + at least one confirm
    if avg_rsi > 58 and both_macd_bull:
        return "BULLISH"
    if avg_rsi > 65 and one_macd_bull:
        return "BULLISH"
    # BEARISH fallback with partial confirmation
    if avg_rsi < 42 and one_macd_bear:
        return "BEARISH"
    return "SIDEWAYS"


async def ai_market_analysis(session) -> str:
    eth = latest_indicators.get("ETH/USDT:USDT", {})
    btc = latest_indicators.get("BTC/USDT:USDT", {})
    if not eth.get("price"):
        return "SIDEWAYS"
    if not GEMINI_API_KEY:
        return _indicator_regime()
    prompt = (
        f"Crypto analyst. ETH RSI={eth.get('rsi', 50):.1f} "
        f"MACD={eth.get('macd_hist', 0):.6f}\n"
        f"BTC RSI={btc.get('rsi', 50):.1f} ETH/BTC: {_eth_btc_trend()}\n"
        f"Reply ONLY ONE WORD: STRONG_BULLISH BULLISH SIDEWAYS BEARISH STRONG_BEARISH"
    )
    url = GEMINI_URL.format(model=GEMINI_MODEL, key=GEMINI_API_KEY)
    ai_regime = None
    try:
        async with session.post(
            url,
            json={"contents": [{"parts": [{"text": prompt}]}]},
            timeout=aiohttp.ClientTimeout(total=15),
        ) as resp:
            data = await resp.json()
            # 429 = quota exceeded — fall through to indicator regime
            if resp.status == 429:
                logger.warning("🤖 Gemini quota exceeded (429) — using indicator regime")
                return _indicator_regime()
            if resp.status != 200:
                logger.warning("🤖 Gemini HTTP %d — using indicator regime", resp.status)
                return _indicator_regime()
            r = (
                data.get("candidates", [{}])[0]
                    .get("content", {})
                    .get("parts", [{}])[0]
                    .get("text", "SIDEWAYS")
                    .strip().upper().split()[0]
            )
            valid = {"STRONG_BULLISH", "BULLISH", "SIDEWAYS", "BEARISH", "STRONG_BEARISH"}
            ai_regime = r if r in valid else "SIDEWAYS"
    except Exception as e:
        logger.debug("Gemini AI error: %s", e)

    if ai_regime is None:
        return _indicator_regime()

    # FIX-43: если Gemini говорит SIDEWAYS, но индикаторы показывают явный тренд —
    # доверяем индикаторам.
    ind_regime = _indicator_regime()
    if ai_regime == "SIDEWAYS" and ind_regime != "SIDEWAYS":
        logger.info("🤖 AI=SIDEWAYS overridden by indicators → %s", ind_regime)
        return ind_regime
    return ai_regime


async def watch_ai_regime_task(session):
    global current_regime
    while True:
        try:
            ai_regime = await ai_market_analysis(session)
            if os.getenv("AMR_PRIMARY_REGIME", "false").lower() == "true":
                logger.info("🤖 AI Regime advisory → %s (AMR primary)", ai_regime)
            else:
                current_regime = ai_regime
                logger.info("🤖 AI Regime → %s", current_regime)
        except Exception as e:
            logger.error("AI Regime: %s", e)
            if os.getenv("AMR_PRIMARY_REGIME", "false").lower() != "true":
                current_regime = "SIDEWAYS"
        await asyncio.sleep(AI_REGIME_UPDATE_INTERVAL)


async def _gemini_post(payload: dict, timeout: float = 12.0) -> Optional[str]:
    """Low-level Gemini REST call. Returns raw text or None on error."""
    if not GEMINI_API_KEY or _gemini_session is None:
        return None
    url = GEMINI_URL.format(model=GEMINI_MODEL, key=GEMINI_API_KEY)
    try:
        async with _gemini_session.post(
            url, json=payload,
            timeout=aiohttp.ClientTimeout(total=timeout),
        ) as resp:
            data = await resp.json()
            return (
                data.get("candidates", [{}])[0]
                    .get("content", {})
                    .get("parts", [{}])[0]
                    .get("text", "")
                    .strip()
            )
    except Exception as e:
        logger.debug("Gemini call error: %s", e)
        return None


async def gemini_batch_exit_analysis(positions_data: list) -> list:
    """
    Ask Gemini if multiple positions should be exited now.
    Returns list of symbols to close now.
    """
    to_evaluate = []
    for pd in positions_data:
        symbol = pd["symbol"]
        pos = pd["pos"]
        data = pd["data"]
        ts, result = _exit_analysis_cache.get(symbol, (0, False))
        if time.time() - ts < _EXIT_ANALYSIS_INTERVAL:
            continue
        to_evaluate.append(pd)

    if not to_evaluate:
        return []

    lines = ["Should I close or hold these positions?"]
    for pd in to_evaluate:
        p = pd["pos"]
        d = pd["data"]
        held = (time.time() - p.get("open_time", time.time())) / 60
        entry = p["entry_price"]
        price = d["price"]
        pnl = ((price - entry)/entry if p["side"] == "LONG" else (entry - price)/entry) * 100
        sym = pd["symbol"]
        lines.append(f"- {sym}: {p['side']} PnL={pnl:+.2f}% Held={held:.0f}m Entry={entry:.4f} Cur={price:.4f} RSI={d.get('rsi',50):.1f} MACD={d.get('macd_hist',0):.6f} RVOL={d.get('rvol',1):.2f}")

    lines.append(f"\nMarket Regime: {current_regime}")
    lines.append("Reply ONLY with a comma-separated list of symbols that should be CLOSED. If none, reply 'NONE'.")

    prompt = "\n".join(lines)
    reply = await _gemini_post({"contents": [{"parts": [{"text": prompt}]}]}, timeout=3.0)
    
    close_symbols = []
    if reply:
        r = reply.upper()
        if "NONE" not in r:
            close_symbols = [s.strip() for s in r.split(",") if s.strip()]

    # Cache results for everything we evaluated
    for pd in to_evaluate:
        sym = pd["symbol"]
        should_close = any(sym in cs for cs in close_symbols)
        _exit_analysis_cache[sym] = (time.time(), should_close)
        if should_close:
            logger.info("🤖 Gemini EXIT signal for %s", sym)

    return close_symbols

async def gemini_exit_analysis(symbol: str, pos: dict, data: dict) -> bool:
    """
    Ask Gemini if position should be exited now.
    Returns True = close now, False = hold.
    Cached per symbol for _EXIT_ANALYSIS_INTERVAL seconds.
    """
    ts, result = _exit_analysis_cache.get(symbol, (0, False))
    if time.time() - ts < _EXIT_ANALYSIS_INTERVAL:
        return result

    held_min = (time.time() - pos.get("open_time", time.time())) / 60
    pnl_pct  = (
        (data["price"] - pos["entry_price"]) / pos["entry_price"]
        if pos["side"] == "LONG"
        else (pos["entry_price"] - data["price"]) / pos["entry_price"]
    ) * 100

    prompt = (
        f"Trading position:\n"
        f"Symbol={symbol} Side={pos['side']} PnL={pnl_pct:+.2f}%\n"
        f"Held={held_min:.0f}min Entry={pos['entry_price']:.4f} Current={data['price']:.4f}\n"
        f"RSI={data.get('rsi',50):.1f} MACD={data.get('macd_hist',0):.6f} "
        f"RVOL={data.get('rvol',1):.2f} Regime={current_regime}\n"
        f"Reply ONLY ONE WORD: CLOSE or HOLD"
    )
    reply = await _gemini_post({"contents": [{"parts": [{"text": prompt}]}]})
    should_close = reply is not None and "CLOSE" in reply.upper()
    _exit_analysis_cache[symbol] = (time.time(), should_close)
    if should_close:
        logger.info("🤖 Gemini EXIT signal for %s (PnL=%+.2f%% held=%.0fmin)",
                    symbol, pnl_pct, held_min)
    return should_close


async def gemini_trade_explanation(symbol: str, side: str, data: dict,
                                   score: int, boosts: list) -> str:
    """Generate human-readable trade explanation for Telegram."""
    prompt = (
        f"Crypto trade opened: {symbol} {side}\n"
        f"RSI={data.get('rsi',50):.1f} MACD={data.get('macd_hist',0):.6f} "
        f"RVOL={data.get('rvol',1):.2f} Score={score} Regime={current_regime}\n"
        f"Signals: {', '.join(boosts) if boosts else 'none'}\n"
        f"Write ONE short sentence (max 15 words) explaining why this trade was taken."
    )
    reply = await _gemini_post({"contents": [{"parts": [{"text": prompt}]}]})
    return reply or ""


async def gemini_postmortem(symbol: str, side: str, pnl: float,
                            pos: dict, data: dict) -> str:
    """Analyse a losing trade and return explanation string."""
    held_min = (time.time() - pos.get("open_time", time.time())) / 60
    prompt = (
        f"Lost trade analysis:\n"
        f"Symbol={symbol} Side={side} PnL={pnl:+.2f}$ held={held_min:.0f}min\n"
        f"Entry={pos.get('entry_price',0):.4f} Exit={data.get('price',0):.4f}\n"
        f"RSI={data.get('rsi',50):.1f} MACD={data.get('macd_hist',0):.6f} "
        f"RVOL={data.get('rvol',1):.2f} Regime={current_regime}\n"
        f"In 1-2 sentences: what went wrong and what signal was misleading?"
    )
    reply = await _gemini_post({"contents": [{"parts": [{"text": prompt}]}]})
    return reply or ""


async def gemini_weight_update_task():
    """
    Hourly: ask Gemini to suggest score weight multipliers based on current market.
    Updates _dyn_weights dict used in compute_entry_score().
    """
    global _dyn_weights, _dyn_weights_updated
    while True:
        await asyncio.sleep(3600)
        try:
            eth = latest_indicators.get("ETH/USDT:USDT", {})
            btc = latest_indicators.get("BTC/USDT:USDT", {})
            # IMPROVE-8: include journal stats so Gemini can base weights on real performance
            st = journal.stats()
            cur_w = {k: round(v, 3) for k, v in _dyn_weights.items()}
            prompt = (
                f"Crypto futures bot performance: Regime={current_regime}\n"
                f"ETH RSI={eth.get('rsi',50):.1f} RVOL={eth.get('rvol',1):.2f} MACD={eth.get('macd_hist',0):+.5f}\n"
                f"BTC RSI={btc.get('rsi',50):.1f} RVOL={btc.get('rvol',1):.2f}\n"
                f"Journal: trades={st.get('trades',0)} WR={st.get('winrate',0):.1%} "
                f"PF={st.get('profit_factor',1):.2f} avg_pnl={st.get('avg_pnl',0):.3f}\n"
                f"Current weights: {cur_w}\n"
                f"Based on market regime and bot performance, suggest score weight multipliers (0.5-2.0).\n"
                f"Reply with JSON only, all 8 keys required:\n"
                f'{{\"RSI\":1.0,\"DELTA\":1.0,\"RVOL\":1.0,\"AGG\":1.0,\"HTF\":1.0,'
                f'\"MACD\":1.0,\"EMA50\":1.0,\"PA\":1.0}}'
            )
            reply = await _gemini_post({"contents": [{"parts": [{"text": prompt}]}]}, timeout=15)
            if reply:
                import re as _re
                m = _re.search(r'\{[^}]+\}', reply)
                if m:
                    raw = json.loads(m.group())
                    # IMPROVE-8: accept all 8 weight keys
                    keys = {"RSI", "DELTA", "RVOL", "AGG", "HTF", "MACD", "EMA50", "PA"}
                    new_w = {k: max(0.5, min(2.0, float(v)))
                             for k, v in raw.items() if k in keys}
                    if len(new_w) >= 5:   # partial updates OK if Gemini omits some keys
                        _dyn_weights.update(new_w)
                        _dyn_weights_updated = time.time()
                        logger.info("🤖 Gemini weights updated (trades=%d WR=%.1f%%): %s",
                                    st.get('trades', 0), st.get('winrate', 0) * 100, new_w)
        except Exception as e:
            logger.debug("gemini_weight_update_task: %s", e)


# ==================== WATCHERS ====================
async def watch_ohlcv_task(symbol: str):
    async def _inner():
        while True:
            candles = await exchange.watch_ohlcv(symbol, TIMEFRAME)
            merged  = _insert_candles(_ohlcv_raw[symbol], candles)
            ohlcv_cache[symbol] = merged
            if time.time() < _bad_rsi_skip.get(symbol, 0):
                continue
            ind = calculate_indicators(merged)
            if ind:
                if _is_bad_rsi(ind["rsi"]):
                    _bad_rsi_count[symbol] += 1
                    if _bad_rsi_count[symbol] >= 3:
                        logger.warning(
                            "⚠️ %s bad RSI=%.1f (%dx) — skip 30s",
                            symbol, ind["rsi"], _bad_rsi_count[symbol],
                        )
                        _bad_rsi_skip[symbol] = time.time() + 30
                else:
                    _bad_rsi_count[symbol] = 0
                    ind["_updated_ts"] = time.time()
                    latest_indicators[symbol] = ind
    await watch_with_backoff(f"ohlcv_{symbol}", _inner)


async def watch_ohlcv_htf_task(symbol: str):
    async def _inner():
        while True:
            candles = await exchange.watch_ohlcv(symbol, TIMEFRAME_HTF)
            merged  = _insert_candles(_ohlcv_htf_raw[symbol], candles)
            ohlcv_htf_cache[symbol] = merged
            ind = calculate_indicators(merged)
            if ind and not _is_bad_rsi(ind["rsi"]):
                ind["_updated_ts"] = time.time()
                latest_indicators_htf[symbol] = ind
    await watch_with_backoff(f"htf_{symbol}", _inner)


async def watch_ohlcv_macro_task(symbol: str):
    async def _inner():
        while True:
            candles = await exchange.watch_ohlcv(symbol, TIMEFRAME_MACRO)
            merged  = _insert_candles(_ohlcv_macro_raw[symbol], candles)
            ohlcv_macro_cache[symbol] = merged
            ind = calculate_indicators(merged)
            if ind and not _is_bad_rsi(ind["rsi"]):
                ind["_updated_ts"] = time.time()
                latest_indicators_macro[symbol] = ind
    await watch_with_backoff(f"macro_{symbol}", _inner)


async def watch_trades_task(symbol: str):
    async def _inner():
        while True:
            trades = await exchange.watch_trades(symbol)
            now    = time.time()
            for t in trades:
                usd     = float(t.get("price", 0)) * float(t.get("amount", 0))
                is_sell = t.get("info", {}).get("m", False)
                tick_delta_cache[symbol].append((now, -usd if is_sell else usd))
    await watch_with_backoff(f"trades_{symbol}", _inner)


async def watch_markprice_task(symbol: str):
    b_sym = SYMBOL_TO_BINANCE.get(symbol, "").lower()
    if not b_sym:
        return
    url = f"wss://fstream.binance.com/ws/{b_sym}@markPrice@1s"

    async def _inner():
        async with aiohttp.ClientSession() as sess:
            async with sess.ws_connect(url, heartbeat=30) as ws:
                async for msg in ws:
                    if msg.type == aiohttp.WSMsgType.TEXT:
                        try:
                            p = float(json.loads(msg.data).get("p", 0))
                            if p > 0:
                                markprice_cache[symbol] = p
                                markprice_ts[symbol] = time.time()
                        except Exception:
                            pass
    await watch_with_backoff(f"mark_{symbol}", _inner)


async def watch_orderbook_task(symbol: str):
    async def _inner():
        while True:
            ob   = await exchange.watch_order_book(symbol, limit=20)
            bids = ob.get("bids", [])
            asks = ob.get("asks", [])
            if bids and asks:
                best_bid = float(bids[0][0])
                best_ask = float(asks[0][0])
                if best_bid > 0 and best_ask >= best_bid:
                    book_bid_cache[symbol] = best_bid
                    book_ask_cache[symbol] = best_ask
                    book_ticker_ts[symbol] = time.time()
                bv = sum(float(b[1]) for b in bids[:10])
                av = sum(float(a[1]) for a in asks[:10])
                orderbook_cache[symbol] = bv / av if av > 0 else 1.0
                aw, _ = find_strong_wall([(float(a[0]), float(a[1])) for a in asks[:20]])
                bw, _ = find_strong_wall([(float(b[0]), float(b[1])) for b in bids[:20]])
                liquidity_walls_cache[symbol] = {"ask_wall": aw, "bid_wall": bw}
    await watch_with_backoff(f"ob_{symbol}", _inner)


async def watch_funding_task():
    while True:
        try:
            for s in SYMBOLS:
                try:
                    f = await exchange.fetch_funding_rate(s)
                    if f:
                        funding_cache[s] = float(f.get("fundingRate", 0))
                except asyncio.CancelledError:
                    raise
                except Exception:
                    pass
                await asyncio.sleep(0.1)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error("watch_funding: %s", e)
        await asyncio.sleep(55)


async def watch_oi_task():
    while True:
        try:
            for s in SYMBOLS:
                try:
                    oi = await exchange.fetch_open_interest(s)
                    if oi:
                        prev = oi_cache.get(s, {}).get("value", oi.get("openInterestValue", 0))
                        curr = oi.get("openInterestValue", 0)
                        oi_cache[s] = {
                            "value":     curr,
                            "delta_pct": (curr - prev) / prev if prev > 0 else 0,
                        }
                except asyncio.CancelledError:
                    raise
                except Exception:
                    pass
                await asyncio.sleep(0.1)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error("watch_oi: %s", e)
        await asyncio.sleep(55)


async def watch_liquidation_task():
    # Для 20 пар объединяем в один combined stream
    syms = [SYMBOL_TO_BINANCE[s].lower() for s in SYMBOLS if SYMBOL_TO_BINANCE.get(s)]
    if not syms:
        logger.warning("watch_liquidation: no mapped Binance symbols, task skipped")
        return

    async def _inner():
        # Binance позволяет до 1024 streams в одном соединении
        streams = "/".join(f"{s}@forceOrder" for s in syms)
        url     = f"wss://fstream.binance.com/ws/{streams}"
        async with aiohttp.ClientSession() as sess:
            async with sess.ws_connect(url, heartbeat=30) as ws:
                async for msg in ws:
                    if msg.type == aiohttp.WSMsgType.TEXT:
                        try:
                            e   = json.loads(msg.data).get("o", {})
                            sym = e.get("s", "")
                            usd = float(e.get("p", 0)) * float(e.get("q", 0))
                            if sym and usd > LIQUIDATION_SPIKE_USD:
                                liquidation_cache[sym] = {
                                    "side": e.get("S", ""),
                                    "usd":  usd,
                                    "time": time.time(),
                                }
                                await _append_liq_history(sym, usd)
                        except Exception:
                            pass
    await watch_with_backoff("liq_ws", _inner)


async def watch_positions_task():
    async def _inner():
        while True:
            try:
                raw = await exchange.watch_positions()
                for p in raw:
                    sym = p.get("symbol")
                    if sym not in SYMBOLS:
                        continue
                    parsed = parse_exchange_position_row(p)
                    async with symbol_locks[sym]:
                        if parsed and parsed["amount"] > 0:
                            side      = parsed["side"]
                            contracts = parsed["amount"]
                            if sym not in positions:
                                protection = await fetch_position_protection(sym, side)
                                row_sl = _safe_float(p.get("stopLossPrice"), 0.0)
                                row_tp = _safe_float(p.get("takeProfitPrice"), 0.0)
                                positions[sym] = normalize_position_state({
                                    "side":        side,
                                    "entry_price": parsed["entry_price"],
                                    "amount":      contracts,
                                    "leverage":    int(p.get("leverage", LEVERAGE) or LEVERAGE),
                                    "sl":          row_sl or protection.get("sl", 0.0),
                                    "tp":          row_tp or protection.get("tp", 0.0),
                                    "open_time":   _extract_position_open_time(p, protection.get("open_time") or time.time()),
                                    "trail_sl":    0.0,
                                    "trend":       current_regime,
                                    "regime":      current_regime,
                                    "size_usd":    round(parsed["entry_price"] * contracts, 4),
                                    "_reconciled": True,
                                })
                            else:
                                positions[sym]["entry_price"] = parsed["entry_price"]
                                positions[sym]["amount"]      = contracts
                                positions[sym] = normalize_position_state(positions[sym])
                        else:
                            if sym in positions and not positions[sym].get("_closing"):
                                pos = positions[sym]
                                positions[sym]["_closing"] = True  # блокируем повторную запись
                                # Record PnL for exchange-closed position (SL/TP triggered)
                                entry  = pos.get("entry_price", 0)
                                amount = pos.get("amount", 0)

                                exit_price = 0
                                pnl = None
                                flat_exec = await fetch_exchange_flat_execution(sym, pos)
                                if flat_exec:
                                    amount = float(flat_exec["amount"])
                                    exit_price = float(flat_exec["exit_price"])
                                    pnl = float(flat_exec["pnl"])
                                    logger.info(
                                        "watch_pos %s: recovered exchange flat via %s amount=%.6f exit=%.8f gross=%.4f fee=%.4f pnl=%.4f fills=%s",
                                        sym,
                                        flat_exec.get("source", "unknown"),
                                        amount,
                                        exit_price,
                                        float(flat_exec.get("gross_pnl") or 0.0),
                                        float(flat_exec.get("fee") or 0.0),
                                        pnl,
                                        flat_exec.get("fills"),
                                    )

                                # Attempt to fetch actual execution order.
                                # Rules:
                                #   - iterate newest-first (no reversed) to get most recent fill
                                #   - only accept orders closed AFTER position open_time (skip stale fills)
                                #   - skip cancelled orders (ccxt status "canceled")
                                if not flat_exec:
                                    try:
                                        closed_orders = await exchange.fetch_closed_orders(sym, limit=5)
                                        closing_side = "BUY" if pos["side"] == "SHORT" else "SELL"
                                        pos_open_ts = pos.get("open_time", 0) * 1000  # ms
                                        for o in reversed(closed_orders):  # reversed = newest first (Binance returns asc)
                                            if str(o.get("status", "")).lower() not in ("closed", "filled"):
                                                continue
                                            if str(o.get("side", "")).upper() != closing_side:
                                                continue
                                            # Reject orders older than position open
                                            o_ts = float(o.get("timestamp") or o.get("lastTradeTimestamp") or 0)
                                            if pos_open_ts > 0 and o_ts > 0 and o_ts < pos_open_ts:
                                                logger.debug("watch_pos %s: skip stale closed order ts=%.0f < open=%.0f",
                                                             sym, o_ts / 1000, pos_open_ts / 1000)
                                                continue
                                            ep = float(o.get("average") or o.get("price") or 0)
                                            if ep > 0:
                                                exit_price = ep
                                                break
                                    except Exception as e:
                                        logger.debug("Failed fetching closed orders %s: %s", sym, e)

                                if not exit_price:
                                    exit_price = (
                                        float(p.get("markPrice", 0) or 0)
                                        or latest_indicators.get(sym, {}).get("price", 0)
                                        or entry
                                    )

                                if entry > 0 and amount > 0 and exit_price > 0:
                                    gross_for_dataset = (
                                        float(flat_exec.get("gross_pnl") or 0.0)
                                        if flat_exec
                                        else (
                                            (exit_price - entry) * amount
                                            if pos["side"] == "LONG"
                                            else (entry - exit_price) * amount
                                        )
                                    )
                                    fee_for_dataset = (
                                        float(flat_exec.get("fee") or 0.0)
                                        if flat_exec
                                        else estimate_roundtrip_fees(entry, exit_price, amount)
                                    )
                                    if pnl is None:
                                        pnl = gross_for_dataset - fee_for_dataset
                                    pnl_pct, pnl_r = compute_trade_outcome_metrics(pos, entry, exit_price, amount, pnl)

                                    await register_pnl(pnl)
                                    outcome = "WIN" if pnl > 0 else "LOSS"
                                    journal.record(sym, pos["side"], pnl, outcome)
                                    journal.log_stats()
                                    features = pos.get("entry_features") or build_features(sym, pos["side"],
                                                   pos.get("trend", current_regime),
                                                   pos.get("confidence", 0))
                                    if isinstance(features, dict) and flat_exec:
                                        features = features | {
                                            "exchange_close_source": flat_exec.get("source"),
                                            "exchange_close_fills": flat_exec.get("fills"),
                                            "exchange_close_amount": round(amount, 8),
                                            "exchange_close_exit_price": round(exit_price, 8),
                                            "exchange_close_gross_pnl": round(float(flat_exec.get("gross_pnl") or 0.0), 8),
                                            "exchange_close_fee": round(float(flat_exec.get("fee") or 0.0), 8),
                                        }
                                    fire_and_forget(save_trade_sample(
                                        sym, pos["side"],
                                        features,
                                        outcome, pnl,
                                        exit_reason="exchange_sl_tp",
                                        hold_minutes=(time.time() - pos.get("open_time", time.time())) / 60,
                                        pnl_pct=pnl_pct,
                                        pnl_r=pnl_r,
                                        entry_price=entry,
                                        exit_price=exit_price,
                                        amount=amount,
                                        gross_pnl=gross_for_dataset,
                                        fee=fee_for_dataset,
                                        close_source=flat_exec.get("source") if flat_exec else "watch_positions",
                                        close_fills=flat_exec.get("fills") if flat_exec else None,
                                    ))
                                    icon = "🟢" if pnl > 0 else "🔴"
                                    msg  = (f"{icon} CLOSED(exch) {sym} {pos['side']} "
                                            f"| PnL:{pnl:+.2f}\nSL/TP triggered by exchange")
                                    logger.info(msg)
                                    # Используем ensure_future чтобы TG-уведомление не терялось при полном семафоре
                                    asyncio.ensure_future(send_telegram(msg))
                                # After a LOSS enforce MIN_LOSS_COOLDOWN (≥300s) to prevent
                                # rapid retry spirals when cooldown is reduced (e.g. training mode 60s)
                                if pnl <= 0:
                                    apply_symbol_cooldown(sym, MIN_LOSS_COOLDOWN)
                                    _sym_loss_streak[sym] += 1
                                    if _sym_loss_streak[sym] >= SYM_LOSS_STREAK_MAX:
                                        _sym_loss_cd_until[sym] = time.time() + SYM_LOSS_STREAK_CD
                                        logger.warning(
                                            "⛔ %s: %d consecutive losses → %.0fh cooldown",
                                            sym, _sym_loss_streak[sym], SYM_LOSS_STREAK_CD / 3600
                                        )
                                        fire_and_forget(send_telegram(
                                            f"⛔ {sym}: {_sym_loss_streak[sym]} consecutive losses → "
                                            f"{SYM_LOSS_STREAK_CD//3600}h cooldown"
                                        ))
                                else:
                                    _sym_loss_streak[sym] = 0
                                drop_local_position_state(sym, "exchange_sl_tp_ws")
                                # Cancel paired orphan order (SL orphan if TP hit, TP orphan if SL hit)
                                fire_and_forget(cancel_symbol_orders(sym))
            except ccxt_sync.NotSupported:
                logger.warning("watch_positions: NotSupported (demo) — retry 30s")
                await asyncio.sleep(30)
            except Exception as e:
                logger.error("watch_positions: %s", e)
                await asyncio.sleep(10)
    await watch_with_backoff("watch_positions", _inner)


async def pattern_update_task():
    while True:
        try:
            for symbol in SYMBOLS:
                c = (latest_indicators.get(symbol) or {}).get("last_candles", [])
                if len(c) >= 3:
                    pat = "NONE"
                    if (c[-3]["close"] > c[-3]["open"] and
                            c[-2]["close"] > c[-2]["open"] and
                            c[-1]["close"] < c[-1]["open"]):
                        pat = "BEARISH_3"
                    if (c[-3]["close"] < c[-3]["open"] and
                            c[-2]["close"] < c[-2]["open"] and
                            c[-1]["close"] > c[-1]["open"]):
                        pat = "BULLISH_3"
                    pattern_cache[symbol] = (time.time(), pat)
        except Exception:
            pass
        await asyncio.sleep(PATTERN_CACHE_TTL)


# ==================== TRADING ====================
async def close_position(symbol: str, reason: str):
    async with symbol_locks[symbol]:
        if symbol not in positions:
            return
        if positions[symbol].get("_closing"):
            logger.debug("close_position %s: already closing, skip", symbol)
            return
        positions[symbol]["_closing"] = True
        pos = positions[symbol]
        try:
            live_pos = await fetch_live_position(symbol)
            if not live_pos:
                logger.warning(
                    "close_position %s: no live position on exchange, dropping stale local state",
                    symbol,
                )
                # Record trade even though position vanished (exchange closed it)
                if not pos.get("_closing_recorded"):
                    try:
                        _entry  = float(pos.get("entry_price") or 0)
                        _amount = float(pos.get("amount") or 0)
                        _exit_price = latest_indicators.get(symbol, {}).get("price") or _entry
                        _pnl = None
                        _exit_reason = reason or "stale_cleaned"
                        _flat_exec = await fetch_exchange_flat_execution(symbol, pos)
                        if _flat_exec:
                            _amount = float(_flat_exec["amount"])
                            _exit_price = float(_flat_exec["exit_price"])
                            _pnl = float(_flat_exec["pnl"])
                            _exit_reason = _infer_flat_exit_reason(pos, _exit_price, reason)
                            logger.info(
                                "close_position %s: recovered exchange flat via %s amount=%.6f exit=%.8f gross=%.4f fee=%.4f pnl=%.4f fills=%s",
                                symbol,
                                _flat_exec.get("source", "unknown"),
                                _amount,
                                _exit_price,
                                float(_flat_exec.get("gross_pnl") or 0.0),
                                float(_flat_exec.get("fee") or 0.0),
                                _pnl,
                                _flat_exec.get("fills"),
                            )
                        else:
                            try:
                                _closed_orders = await exchange.fetch_closed_orders(symbol, limit=5)
                                _close_side = "BUY" if pos["side"] == "SHORT" else "SELL"
                                _pos_open_ts = float(pos.get("open_time") or 0) * 1000
                                for _o in reversed(_closed_orders):
                                    if str(_o.get("status","")).lower() not in ("closed","filled"): continue
                                    if str(_o.get("side","")).upper() != _close_side: continue
                                    _o_ts = float(_o.get("timestamp") or 0)
                                    if _pos_open_ts > 0 and _o_ts > 0 and _o_ts < _pos_open_ts: continue
                                    _ep = float(_o.get("average") or _o.get("price") or 0)
                                    if _ep > 0:
                                        _exit_price = _ep
                                        _exit_reason = _infer_flat_exit_reason(pos, _exit_price, reason)
                                        break
                            except Exception:
                                pass
                        if _entry > 0 and _amount > 0:
                            _gross_for_dataset = (
                                float(_flat_exec.get("gross_pnl") or 0.0)
                                if _flat_exec
                                else (
                                    (_exit_price - _entry) * _amount
                                    if pos["side"] == "LONG"
                                    else (_entry - _exit_price) * _amount
                                )
                            )
                            _fee_for_dataset = (
                                float(_flat_exec.get("fee") or 0.0)
                                if _flat_exec
                                else estimate_roundtrip_fees(_entry, _exit_price, _amount)
                            )
                            if _pnl is None:
                                _pnl = _gross_for_dataset - _fee_for_dataset
                            _outcome = "WIN" if _pnl > 0 else "LOSS"
                            _pnl_pct, _pnl_r = compute_trade_outcome_metrics(pos, _entry, _exit_price, _amount, _pnl)
                            await register_pnl(_pnl)
                            journal.record(symbol, pos["side"], _pnl, _outcome)
                            _features = pos.get("entry_features") or build_features(symbol, pos["side"],
                                pos.get("trend", current_regime), pos.get("confidence", 0))
                            if isinstance(_features, dict) and _flat_exec:
                                _features = _features | {
                                    "stale_close_source": _flat_exec.get("source"),
                                    "stale_close_fills": _flat_exec.get("fills"),
                                    "stale_close_amount": round(_amount, 8),
                                    "stale_close_exit_price": round(_exit_price, 8),
                                    "stale_close_gross_pnl": round(float(_flat_exec.get("gross_pnl") or 0.0), 8),
                                    "stale_close_fee": round(float(_flat_exec.get("fee") or 0.0), 8),
                                }
                            await save_trade_sample(
                                symbol, pos["side"],
                                _features,
                                _outcome, _pnl, exit_reason=_exit_reason,
                                hold_minutes=(time.time() - float(pos.get("open_time") or time.time())) / 60,
                                pnl_pct=_pnl_pct,
                                pnl_r=_pnl_r,
                                entry_price=_entry,
                                exit_price=_exit_price,
                                amount=_amount,
                                gross_pnl=_gross_for_dataset,
                                fee=_fee_for_dataset,
                                close_source=_flat_exec.get("source") if _flat_exec else "close_position_no_live",
                                close_fills=_flat_exec.get("fills") if _flat_exec else None,
                            )
                            pos["_closing_recorded"] = True
                            _icon = "🟢" if _pnl > 0 else "🔴"
                            if time.time() - _stale_position_tombstones.get(symbol, 0) > 60:
                                asyncio.ensure_future(send_telegram(
                                    f"{_icon} CLOSED(stale) {symbol} {pos['side']} | PnL:{_pnl:+.2f}\n{_exit_reason}"))
                            if _pnl <= 0:
                                apply_symbol_cooldown(symbol, MIN_LOSS_COOLDOWN)
                                _sym_loss_streak[symbol] += 1
                            else:
                                _sym_loss_streak[symbol] = 0
                    except Exception as _rec_e:
                        logger.warning("close_position %s: failed to record stale trade: %s", symbol, _rec_e)
                drop_local_position_state(symbol, "close_position_no_live")
                return

            pos["side"] = live_pos["side"]
            pos["amount"] = live_pos["amount"]
            if live_pos["entry_price"] > 0:
                pos["entry_price"] = live_pos["entry_price"]
            positions[symbol] = normalize_position_state(pos)
            pos = positions[symbol]

            await cancel_symbol_orders(symbol)

            close_side = "sell" if pos["side"] == "LONG" else "buy"
            close_params = build_close_order_params(pos["side"])
            amount = _safe_float(pos["amount"], 0.0)
            order = None
            try:
                order = await create_order_fast(
                    symbol=symbol,
                    order_type="market",
                    side=close_side,
                    amount=amount,
                    params=close_params,
                )
            except Exception as e:
                live_after_error = await fetch_live_position(symbol)
                if not live_after_error:
                    logger.warning("close_position %s: position already flat after order error, cleaning up", symbol)
                    # Try to record the trade to dataset (position was closed by exchange)
                    if not pos.get("_closing_recorded"):
                        try:
                            _entry  = float(pos.get("entry_price") or 0)
                            _amount = float(pos.get("amount") or 0)
                            _exit_price = 0.0
                            try:
                                _closed_orders = await exchange.fetch_closed_orders(symbol, limit=5)
                                _close_side = "BUY" if pos["side"] == "SHORT" else "SELL"
                                _pos_open_ts = float(pos.get("open_time") or 0) * 1000
                                for _o in reversed(_closed_orders):
                                    if str(_o.get("status","")).lower() not in ("closed","filled"):
                                        continue
                                    if str(_o.get("side","")).upper() != _close_side:
                                        continue
                                    _o_ts = float(_o.get("timestamp") or 0)
                                    if _pos_open_ts > 0 and _o_ts > 0 and _o_ts < _pos_open_ts:
                                        continue
                                    _ep = float(_o.get("average") or _o.get("price") or 0)
                                    if _ep > 0:
                                        _exit_price = _ep
                                        break
                            except Exception:
                                pass
                            if not _exit_price:
                                _exit_price = latest_indicators.get(symbol, {}).get("price") or _entry
                            if _entry > 0 and _amount > 0 and _exit_price > 0:
                                _raw_pnl = (_exit_price - _entry) * _amount if pos["side"] == "LONG" else (_entry - _exit_price) * _amount
                                _est_fees = estimate_roundtrip_fees(_entry, _exit_price, _amount)
                                _pnl = _raw_pnl - _est_fees
                                _outcome = "WIN" if _pnl > 0 else "LOSS"
                                _pnl_pct, _pnl_r = compute_trade_outcome_metrics(pos, _entry, _exit_price, _amount, _pnl)
                                await register_pnl(_pnl)
                                journal.record(symbol, pos["side"], _pnl, _outcome)
                                fire_and_forget(save_trade_sample(
                                    symbol, pos["side"],
                                    pos.get("entry_features") or build_features(symbol, pos["side"],
                                        pos.get("trend", current_regime), pos.get("confidence", 0)),
                                    _outcome, _pnl,
                                    exit_reason="sl_tp_while_closing",
                                    hold_minutes=(time.time() - float(pos.get("open_time") or time.time())) / 60,
                                    pnl_pct=_pnl_pct,
                                    pnl_r=_pnl_r,
                                    entry_price=_entry,
                                    exit_price=_exit_price,
                                    amount=_amount,
                                    gross_pnl=_raw_pnl,
                                    fee=_est_fees,
                                    close_source="already_flat_after_order_error",
                                ))
                                _icon = "🟢" if _pnl > 0 else "🔴"
                                _msg = f"{_icon} CLOSED(flat) {symbol} {pos['side']} | PnL:{_pnl:+.2f}\n{reason}"
                                logger.info(_msg)
                                asyncio.ensure_future(send_telegram(_msg))
                                if _pnl <= 0:
                                    apply_symbol_cooldown(symbol, MIN_LOSS_COOLDOWN)
                                    _sym_loss_streak[symbol] += 1
                        except Exception as _rec_e:
                            logger.warning("close_position %s: failed to record already-flat trade: %s", symbol, _rec_e)
                    drop_local_position_state(symbol, "already_flat_after_order_error")
                    return
                fallback_params = {"positionSide": "BOTH" if not POSITION_MODE_HEDGED else live_after_error["side"]}
                if POSITION_MODE_HEDGED:
                    logger.warning("close_position %s: retrying without reduceOnly in hedge mode after %s", symbol, e)
                else:
                    logger.warning("close_position %s: retrying market close without reduceOnly after %s", symbol, e)
                last_retry_err = None
                for attempt in range(2):
                    try:
                        order = await create_order_fast(
                            symbol=symbol,
                            order_type="market",
                            side=close_side,
                            amount=live_after_error["amount"],
                            params=fallback_params,
                        )
                        break
                    except Exception as re:
                        last_retry_err = re
                        logger.warning(
                            "close_position %s: retry %d/2 failed: %s",
                            symbol,
                            attempt + 1,
                            re,
                        )
                        await asyncio.sleep(0.25)
                        live_after_error = await fetch_live_position(symbol)
                        if not live_after_error:
                            logger.warning("close_position %s: became flat during retries, cleaning up", symbol)
                            if not pos.get("_closing_recorded"):
                                try:
                                    _entry  = float(pos.get("entry_price") or 0)
                                    _amount = float(pos.get("amount") or 0)
                                    _exit_price = latest_indicators.get(symbol, {}).get("price") or _entry
                                    if _entry > 0 and _amount > 0:
                                        _raw_pnl = (_exit_price - _entry) * _amount if pos["side"] == "LONG" else (_entry - _exit_price) * _amount
                                        _est_fees = estimate_roundtrip_fees(_entry, _exit_price, _amount)
                                        _pnl = _raw_pnl - _est_fees
                                        _outcome = "WIN" if _pnl > 0 else "LOSS"
                                        _pnl_pct, _pnl_r = compute_trade_outcome_metrics(pos, _entry, _exit_price, _amount, _pnl)
                                        await register_pnl(_pnl)
                                        journal.record(symbol, pos["side"], _pnl, _outcome)
                                        fire_and_forget(save_trade_sample(
                                            symbol, pos["side"],
                                            pos.get("entry_features") or build_features(symbol, pos["side"],
                                                pos.get("trend", current_regime), pos.get("confidence", 0)),
                                            _outcome, _pnl, exit_reason="flat_during_retry",
                                            hold_minutes=(time.time() - float(pos.get("open_time") or time.time())) / 60,
                                            pnl_pct=_pnl_pct,
                                            pnl_r=_pnl_r,
                                            entry_price=_entry,
                                            exit_price=_exit_price,
                                            amount=_amount,
                                            gross_pnl=_raw_pnl,
                                            fee=_est_fees,
                                            close_source="flat_during_retry",
                                        ))
                                        _icon = "🟢" if _pnl > 0 else "🔴"
                                        asyncio.ensure_future(send_telegram(
                                            f"{_icon} CLOSED(retry-flat) {symbol} {pos['side']} | PnL:{_pnl:+.2f}\n{reason}"))
                                        if _pnl <= 0:
                                            apply_symbol_cooldown(symbol, MIN_LOSS_COOLDOWN)
                                            _sym_loss_streak[symbol] += 1
                                except Exception as _re:
                                    logger.warning("close_position %s: failed to record retry-flat trade: %s", symbol, _re)
                            drop_local_position_state(symbol, "flat_during_retry")
                            return
                if order is None and last_retry_err is not None:
                    raise last_retry_err

            live_after_close = await fetch_live_position(symbol)
            if live_after_close:
                pos["side"] = live_after_close["side"]
                pos["amount"] = live_after_close["amount"]
                if live_after_close["entry_price"] > 0:
                    pos["entry_price"] = live_after_close["entry_price"]
                pos["_closing"] = False
                positions[symbol] = normalize_position_state(pos)
                save_positions()
                logger.warning(
                    "close_position %s: exchange still shows %s %.6f after close attempt; local state synced",
                    symbol,
                    live_after_close["side"],
                    live_after_close["amount"],
                )
                return

            entry  = pos["entry_price"]
            amount = pos["amount"]
            exit_price = float(order.get("average") or order.get("price") or 0)
            flat_exec = await fetch_exchange_flat_execution(symbol, pos)
            pnl = None
            if flat_exec:
                amount = float(flat_exec["amount"])
                exit_price = float(flat_exec["exit_price"])
                pnl = float(flat_exec["pnl"])
                logger.info(
                    "close_position %s: recovered market close via %s amount=%.6f exit=%.8f gross=%.4f fee=%.4f pnl=%.4f fills=%s",
                    symbol,
                    flat_exec.get("source", "unknown"),
                    amount,
                    exit_price,
                    float(flat_exec.get("gross_pnl") or 0.0),
                    float(flat_exec.get("fee") or 0.0),
                    pnl,
                    flat_exec.get("fills"),
                )

            if not exit_price:
                exit_price = latest_indicators.get(symbol, {}).get("price", entry)

            gross_for_dataset = (
                float(flat_exec.get("gross_pnl") or 0.0)
                if flat_exec
                else (
                    (exit_price - entry) * amount
                    if pos["side"] == "LONG"
                    else (entry - exit_price) * amount
                )
            )
            fee_for_dataset = (
                float(flat_exec.get("fee") or 0.0)
                if flat_exec
                else estimate_roundtrip_fees(entry, exit_price, amount)
            )
            if pnl is None:
                pnl = gross_for_dataset - fee_for_dataset
            pnl_pct, pnl_r = compute_trade_outcome_metrics(pos, entry, exit_price, amount, pnl)

            await register_pnl(pnl)
            outcome = "WIN" if pnl > 0 else "LOSS"
            journal.record(symbol, pos["side"], pnl, outcome)
            journal.log_stats()
            features = pos.get("entry_features") or build_features(symbol, pos["side"],
                               pos.get("trend", current_regime),
                               pos.get("confidence", 0))
            if isinstance(features, dict) and flat_exec:
                features = features | {
                    "manual_close_source": flat_exec.get("source"),
                    "manual_close_fills": flat_exec.get("fills"),
                    "manual_close_amount": round(amount, 8),
                    "manual_close_exit_price": round(exit_price, 8),
                    "manual_close_gross_pnl": round(float(flat_exec.get("gross_pnl") or 0.0), 8),
                    "manual_close_fee": round(float(flat_exec.get("fee") or 0.0), 8),
                }
            await save_trade_sample(
                symbol, pos["side"],
                features,
                outcome, pnl,
                exit_reason=reason,
                hold_minutes=(time.time() - pos.get("open_time", time.time())) / 60,
                pnl_pct=pnl_pct,
                pnl_r=pnl_r,
                entry_price=entry,
                exit_price=exit_price,
                amount=amount,
                gross_pnl=gross_for_dataset,
                fee=fee_for_dataset,
                close_source=flat_exec.get("source") if flat_exec else "close_position",
                close_fills=flat_exec.get("fills") if flat_exec else None,
            )
            icon = "🟢" if pnl > 0 else "🔴"
            msg  = f"{icon} CLOSED {symbol} {pos['side']} | PnL:{pnl:+.2f}\n{reason}"

            # Post-mortem for losing trades
            if pnl < 0:
                try:
                    data = latest_indicators.get(symbol, {})
                    analysis = await gemini_postmortem(symbol, pos["side"], pnl, pos, data)
                    if analysis:
                        msg += f"\n🤖 {analysis}"
                        logger.info("🤖 Post-mortem %s: %s", symbol, analysis)
                except Exception:
                    pass

            # ── Claude anomaly detection after every trade ──
            if _claude is not None:
                try:
                    _trade_record = {
                        "symbol": symbol,
                        "side": pos["side"],
                        "pnl": round(pnl, 2),
                        "outcome": outcome,
                        "entry_price": pos.get("entry_price", 0),
                        "exit_price": exit_price,
                        "hold_minutes": round((time.time() - pos.get("open_time", time.time())) / 60, 1),
                        "regime": current_regime,
                    }
                    _anomaly = await _claude.check_anomaly(_trade_record)
                    if _anomaly:
                        logger.warning("⚠️  Claude anomaly: %s", _anomaly)
                        msg += f"\n⚠️ Anomaly: {_anomaly}"
                except Exception as _ae:
                    logger.debug("Claude anomaly check error: %s", _ae)

            logger.info(msg)
            await send_telegram(msg)
            if pnl <= 0:
                apply_symbol_cooldown(symbol, MIN_LOSS_COOLDOWN)
                _sym_loss_streak[symbol] += 1
                if _sym_loss_streak[symbol] >= SYM_LOSS_STREAK_MAX:
                    _sym_loss_cd_until[symbol] = time.time() + SYM_LOSS_STREAK_CD
                    logger.warning("⛔ %s: %d consecutive losses → %.0fh cooldown",
                                   symbol, _sym_loss_streak[symbol], SYM_LOSS_STREAK_CD / 3600)
                    asyncio.ensure_future(send_telegram(
                        f"⛔ {symbol}: {_sym_loss_streak[symbol]} consecutive losses → "
                        f"{SYM_LOSS_STREAK_CD//3600}h cooldown"))
            else:
                _sym_loss_streak[symbol] = 0
            drop_local_position_state(symbol, "closed")
        except Exception as e:
            logger.error("Close %s: %s", symbol, e)
            if symbol in positions:
                positions[symbol]["_closing"] = False



# ==================== OPEN TRADE HELPERS (IMPROVE-8: split from god function) ====================

async def _ot_guards(symbol: str, side: str) -> Optional[str]:
    """
    Pre-trade gate checks. Returns rejection reason string, or None if all checks pass.
    Must be called INSIDE symbol_locks[symbol].
    """
    if symbol in positions:
        return "already_in_position"
    if bot_stopped:
        return "bot_stopped"
    if len(positions) >= MAX_OPEN_POSITIONS:
        return "max_positions"

    elapsed = time.time() - cooldown_map.get(symbol, 0)
    if elapsed < COOLDOWN_SECONDS:
        logger.info("⏳ Cooldown %s — %.0fs left", symbol, COOLDOWN_SECONDS - elapsed)
        return "cooldown"

    cd_until = _sym_loss_cd_until.get(symbol, 0)
    if time.time() < cd_until:
        logger.info("⛔ LOSS_STREAK %s — %.1fh cooldown left", symbol, (cd_until - time.time()) / 3600)
        return "loss_streak_cooldown"

    global _sym_daily_trades, _sym_daily_reset_day
    now_day = time.time() // 86400
    if now_day > _sym_daily_reset_day:
        _sym_daily_trades = collections.defaultdict(int)
        _sym_daily_reset_day = now_day
    if _sym_daily_trades[symbol] >= MAX_TRADES_PER_SYM_DAILY:
        logger.info("⛔ MAX_DAILY %s: %d trades today, skip", symbol, _sym_daily_trades[symbol])
        return "max_daily"

    if not risk_manager.drawdown_ok():
        logger.info("🚫 Drawdown — skip %s", symbol)
        return "drawdown"
    if not risk_manager.direction_ok(side):
        logger.info("🚫 Direction %s — skip %s", side, symbol)
        return "direction_limit"
    if risk_manager.correlated(symbol):
        logger.info("🚫 Correlated — skip %s", symbol)
        return "correlated"
    if await detect_liq_cluster(symbol):
        logger.info("🚫 LiqCluster — skip %s", symbol)
        return "liq_cluster"

    return None  # all checks passed


async def _ot_compute_sizing(
    symbol: str, side: str, data: dict, final_conf: float,
    regime_mult: float, _local_regime: str, strategy_context: Optional[dict] = None
) -> Optional[dict]:
    """
    Compute position sizing, SL/TP levels and validate minimums.
    Returns dict with all sizing info, or None to skip trade.
    """
    candle_price = data["price"]
    atr          = data["atr"]
    if candle_price <= 0 or atr <= 0:
        return None

    mark_price = float(markprice_cache.get(symbol) or 0.0)
    mark_ts = float(markprice_ts.get(symbol) or 0.0)
    mark_age = time.time() - mark_ts if mark_ts > 0 else float("inf")
    if PRODUCTION_GUARD_ENABLED and PROD_REQUIRE_FRESH_ENTRY_MARK and not TRAINING_MODE:
        if mark_price <= 0.0 or mark_age > PROD_ENTRY_MARK_MAX_AGE_SEC:
            try:
                ticker = await asyncio.wait_for(exchange.fetch_ticker(symbol), timeout=2.5)
                rest_price = float(
                    ticker.get("mark")
                    or ticker.get("last")
                    or ticker.get("close")
                    or (ticker.get("info") or {}).get("markPrice")
                    or 0.0
                )
                if rest_price > 0.0:
                    mark_price = rest_price
                    mark_ts = time.time()
                    markprice_cache[symbol] = mark_price
                    markprice_ts[symbol] = mark_ts
                    mark_age = 0.0
            except Exception as exc:
                logger.debug("entry markprice refresh failed %s: %s", symbol, exc)
        if mark_price <= 0.0 or mark_age > PROD_ENTRY_MARK_MAX_AGE_SEC:
            age_text = "missing" if mark_ts <= 0.0 else f"{mark_age:.1f}s"
            logger.warning(
                "PROD_GUARD %s %s blocked: fresh markprice required (age=%s, max=%.1fs)",
                symbol,
                side,
                age_text,
                PROD_ENTRY_MARK_MAX_AGE_SEC,
            )
            return None
    price = mark_price or candle_price
    strategy_context = strategy_context or {}
    effective_regime = strategy_context.get("regime") or current_regime
    lev   = int(strategy_context.get("leverage") or risk_manager.leverage(data))
    usd   = float(strategy_context.get("trade_usd") or risk_manager.size(data, final_conf, regime_mult))
    explicit_trade_usd = strategy_context.get("trade_usd") is not None
    is_amr_strategy = str(strategy_context.get("strategy") or "").upper() == "AMR"

    if PRODUCTION_GUARD_ENABLED and not TRAINING_MODE:
        position_limit = min(MAX_OPEN_POSITIONS, PROD_MAX_OPEN_POSITIONS)
        if len(positions) >= position_limit:
            logger.warning("PROD_GUARD %s %s blocked: positions %d >= limit %d", symbol, side, len(positions), position_limit)
            return None
        if lev > PROD_MAX_LEVERAGE:
            logger.warning("PROD_GUARD %s %s blocked: leverage %dx > max %dx", symbol, side, lev, PROD_MAX_LEVERAGE)
            return None
        if PROD_REQUIRE_FRESH_AUDIT:
            try:
                audit_path = PROD_AUDIT_FILE if os.path.isabs(PROD_AUDIT_FILE) else os.path.join(os.path.dirname(os.path.abspath(__file__)), PROD_AUDIT_FILE)
                audit_age = time.time() - os.path.getmtime(audit_path)
                if audit_age > PROD_AUDIT_MAX_AGE_SEC:
                    logger.warning("PROD_GUARD %s %s blocked: audit stale %.0fs > %.0fs", symbol, side, audit_age, PROD_AUDIT_MAX_AGE_SEC)
                    return None
            except Exception as exc:
                logger.warning("PROD_GUARD %s %s blocked: audit unavailable (%s)", symbol, side, exc)
                return None

    # Regime-aware side multiplier
    _bullish_regime = effective_regime in ("BULLISH", "STRONG_BULLISH")
    _bearish_regime = effective_regime in ("BEARISH", "STRONG_BEARISH")
    _local_bullish  = _local_regime in ("BULLISH", "STRONG_BULLISH")
    _local_bearish  = _local_regime in ("BEARISH", "STRONG_BEARISH")

    if side == "SHORT" and (_bullish_regime or _local_bullish):
        _side_mult = LONG_SIZE_MULT
        logger.info("📉 SHORT counter-trend (%s/%s) → size_mult=%.2f", effective_regime, _local_regime, _side_mult)
    elif side == "SHORT" and (_bearish_regime or _local_bearish):
        _side_mult = SHORT_SIZE_MULT
    elif side == "LONG" and (_bearish_regime or _local_bearish):
        _side_mult = LONG_SIZE_MULT * 0.85
        logger.info("📈 LONG counter-trend (%s/%s) → size_mult=%.2f", effective_regime, _local_regime, _side_mult)
    elif side == "LONG" and (_bullish_regime or _local_bullish):
        _side_mult = LONG_SIZE_MULT
    else:
        _side_mult = SHORT_SIZE_MULT if side == "SHORT" else LONG_SIZE_MULT

    if explicit_trade_usd:
        min_trade_usd = AMR_TRADE_USD_MIN if is_amr_strategy else TRADE_USD_MIN
        usd = max(min_trade_usd, min(TRADE_USD_MAX, usd))
    else:
        usd = max(TRADE_USD_MIN, min(TRADE_USD_MAX, usd * _side_mult))

    _sym_base = symbol.split("/")[0].replace("1000", "").upper()
    if _sym_base in SYMBOL_WHITELIST and not (is_amr_strategy and explicit_trade_usd):
        usd = max(TRADE_USD_MIN, min(TRADE_USD_MAX, usd * (1.0 + WHITELIST_SIZE_BOOST)))

    if PRODUCTION_GUARD_ENABLED and not TRAINING_MODE and usd * lev > PROD_MAX_POSITION_NOTIONAL_USD:
        logger.warning("PROD_GUARD %s %s blocked: position notional %.2f > max %.2f", symbol, side, usd * lev, PROD_MAX_POSITION_NOTIONAL_USD)
        return None

    sl_m, tp_m = risk_manager.regime_sl_tp(effective_regime, rvol=data.get("rvol", 1.0), local_regime=_local_regime)

    macro_data    = latest_indicators_macro.get(symbol, {})
    htf_data      = latest_indicators_htf.get(symbol, {})
    effective_atr = atr if (atr and atr > price * 0.0001) else (
        htf_data.get("atr") or macro_data.get("atr") or atr
    )
    if not effective_atr or effective_atr <= 0:
        effective_atr = price * 0.005

    raw_amount = usd * lev / price
    try:
        amount = float(exchange.amount_to_precision(symbol, raw_amount))
    except Exception:
        amount = round(raw_amount, 6)

    min_qty = 0.0
    min_notional = 0.0
    try:
        mkt  = exchange.markets.get(symbol) or {}
        lims = mkt.get("limits") or {}
        min_qty      = float((lims.get("amount") or {}).get("min") or 0)
        min_notional = float((lims.get("cost")   or {}).get("min") or 0)
        if min_qty > 0 and amount < min_qty:
            logger.info("⚠️ SKIP %s %s: amount %.6f < min_qty %.6f", symbol, side, amount, min_qty)
            return None
        if min_notional > 0 and amount * price < min_notional:
            logger.info("⚠️ SKIP %s %s: notional %.2f < min_notional %.2f",
                        symbol, side, amount * price, min_notional)
            return None
    except Exception as e:
        logger.debug("min-check %s: %s", symbol, e)

    min_sl_pct = float(os.getenv("MIN_SL_PCT", "0.005"))
    min_sl_dist = price * min_sl_pct
    sl = price - effective_atr * sl_m if side == "LONG" else price + effective_atr * sl_m
    sl_dist = abs(price - sl)
    if sl_dist < min_sl_dist:
        sl = price - min_sl_dist if side == "LONG" else price + min_sl_dist
        sl_dist = min_sl_dist
        logger.info("🛡️ [MIN SL FLOOR] %s SL adjusted to floor: distance %.4f (%.2f%%)", symbol, sl_dist, min_sl_pct * 100)
    target_tp_dist = max(effective_atr * tp_m, sl_dist * MIN_RR_RATIO)
    tp = price + target_tp_dist if side == "LONG" else price - target_tp_dist

    try:
        sl = float(exchange.price_to_precision(symbol, sl))
        tp = float(exchange.price_to_precision(symbol, tp))
    except Exception:
        sl = round(sl, 6)
        tp = round(tp, 6)

    sl_dist = abs(price - sl)
    tp_dist = abs(price - tp)
    rr_ratio = tp_dist / sl_dist if sl_dist > 0 else 0.0
    if sl_dist > 0 and rr_ratio + MIN_RR_TOLERANCE < MIN_RR_RATIO:
        logger.info("⚠️ SKIP %s %s: R:R=%.4f < %.2f", symbol, side, rr_ratio, MIN_RR_RATIO)
        return None
    if sl_dist > 0 and rr_ratio < MIN_RR_RATIO:
        logger.info(
            "🟡 [RR TOLERANCE] %s %s: R:R=%.4f accepted near %.2f tolerance=%.4f",
            symbol,
            side,
            rr_ratio,
            MIN_RR_RATIO,
            MIN_RR_TOLERANCE,
        )

    risk_caps = []
    amr_max_trade_loss = float(strategy_context.get("max_trade_loss_usd") or os.getenv("AMR_MAX_TRADE_LOSS_USD", "0") or 0.0)
    if is_amr_strategy and amr_max_trade_loss > 0:
        risk_caps.append(("AMR_RISK_CAP", amr_max_trade_loss))
    if PRODUCTION_GUARD_ENABLED and PROD_MAX_TRADE_LOSS_USD > 0:
        risk_caps.append(("PROD_GUARD", PROD_MAX_TRADE_LOSS_USD))
    risk_cap_label, risk_cap_usd = min(risk_caps, key=lambda item: item[1]) if risk_caps else ("", 0.0)

    if not TRAINING_MODE and risk_cap_usd > 0 and sl_dist > 0:
        worst_loss = sl_dist * amount
        if worst_loss > risk_cap_usd:
            capped_raw_amount = risk_cap_usd / sl_dist
            try:
                capped_amount = float(exchange.amount_to_precision(symbol, capped_raw_amount))
            except Exception:
                capped_amount = round(capped_raw_amount, 6)
            if capped_amount <= 0:
                logger.warning(
                    "%s %s %s blocked: risk cap %.2f gives zero amount",
                    risk_cap_label, symbol, side, risk_cap_usd,
                )
                return None
            if min_qty > 0 and capped_amount < min_qty:
                logger.warning(
                    "%s %s %s blocked: risk-capped amount %.6f < min_qty %.6f",
                    risk_cap_label, symbol, side, capped_amount, min_qty,
                )
                return None
            if min_notional > 0 and capped_amount * price < min_notional:
                logger.warning(
                    "%s %s %s blocked: risk-capped notional %.2f < min_notional %.2f",
                    risk_cap_label, symbol, side, capped_amount * price, min_notional,
                )
                return None
            old_amount = amount
            old_usd = usd
            amount = capped_amount
            usd = amount * price / max(lev, 1)
            logger.warning(
                "%s %s %s size reduced by risk cap: loss %.2f→%.2f amount %.6f→%.6f usd %.2f→%.2f",
                risk_cap_label,
                symbol,
                side,
                worst_loss,
                sl_dist * amount,
                old_amount,
                amount,
                old_usd,
                usd,
            )

    # Minimum absolute profit check: TP profit must exceed fees + minimum gain
    # Use notional = amount * price instead of margin cost (usd)
    notional = amount * price
    fee_usd = notional * 0.0008  # 0.04% fee * 2 sides of the trade
    tp_profit_usd = (tp_dist / price) * notional
    min_profit_usd = fee_usd * 2.0
    if tp_profit_usd < min_profit_usd:
        logger.info("⚠️ SKIP %s %s: TP profit $%.3f < min $%.3f (ATR too small)",
                    symbol, side, tp_profit_usd, min_profit_usd)
        return None

    if side == "LONG":
        if price >= tp:
            logger.info("⚠️ SKIP %s LONG: markprice %.4f >= TP %.4f", symbol, price, tp); return None
        if price <= sl:
            logger.info("⚠️ SKIP %s LONG: markprice %.4f <= SL %.4f", symbol, price, sl); return None
    else:
        if price <= tp:
            logger.info("⚠️ SKIP %s SHORT: markprice %.4f <= TP %.4f", symbol, price, tp); return None
        if price >= sl:
            logger.info("⚠️ SKIP %s SHORT: markprice %.4f >= SL %.4f", symbol, price, sl); return None

    if PRODUCTION_GUARD_ENABLED and not TRAINING_MODE:
        existing_notional = 0.0
        existing_worst_loss = 0.0
        for _sym, _pos in list(positions.items()):
            if _pos.get("_status") == "PENDING_LIMIT":
                continue
            try:
                _entry = float(_pos.get("entry_price") or 0.0)
                _amount = float(_pos.get("amount") or 0.0)
                _sl = float(_pos.get("sl") or _pos.get("trail_sl") or 0.0)
                if _entry <= 0 or _amount <= 0:
                    continue
                existing_notional += _entry * _amount
                if _sl > 0:
                    existing_worst_loss += abs(_entry - _sl) * _amount
            except Exception:
                continue
        new_notional = price * amount
        new_worst_loss = sl_dist * amount
        if existing_notional + new_notional > PROD_MAX_TOTAL_NOTIONAL_USD:
            logger.warning("PROD_GUARD %s %s blocked: total notional %.2f > max %.2f", symbol, side, existing_notional + new_notional, PROD_MAX_TOTAL_NOTIONAL_USD)
            return None
        if existing_worst_loss + new_worst_loss > PROD_MAX_WORST_CASE_LOSS_USD:
            logger.warning("PROD_GUARD %s %s blocked: worst-case stop loss %.2f > max %.2f", symbol, side, existing_worst_loss + new_worst_loss, PROD_MAX_WORST_CASE_LOSS_USD)
            return None

    return {
        "price": price, "lev": lev, "usd": usd, "amount": amount,
        "sl": sl, "tp": tp, "sl_m": sl_m, "tp_m": tp_m,
        "_side_mult": _side_mult, "_sym_base": _sym_base,
        "effective_atr": effective_atr,
    }


def _entry_book_snapshot(symbol: str) -> tuple[float, float, float]:
    bid = float(book_bid_cache.get(symbol) or 0.0)
    ask = float(book_ask_cache.get(symbol) or 0.0)
    ts = float(book_ticker_ts.get(symbol) or 0.0)
    age = time.time() - ts if ts > 0 else float("inf")
    return bid, ask, age


async def _refresh_entry_book_snapshot(symbol: str) -> tuple[float, float, float]:
    if not PROD_ENTRY_ORDERBOOK_REST_FALLBACK:
        return _entry_book_snapshot(symbol)
    try:
        ob = await asyncio.wait_for(exchange.fetch_order_book(symbol, limit=5), timeout=2.5)
        bids = ob.get("bids") or []
        asks = ob.get("asks") or []
        if bids and asks:
            bid = float(bids[0][0])
            ask = float(asks[0][0])
            if bid > 0 and ask >= bid:
                book_bid_cache[symbol] = bid
                book_ask_cache[symbol] = ask
                book_ticker_ts[symbol] = time.time()
    except Exception as exc:
        logger.debug("entry book refresh failed %s: %s", symbol, exc)
    return _entry_book_snapshot(symbol)


def _is_invalid_leverage_error(exc: Exception) -> bool:
    text = str(exc)
    return (
        "-4028" in text
        or ("leverage" in text.lower() and "not valid" in text.lower())
    )


def _leverage_fallback_candidates(target_lev: int) -> list[int]:
    candidates: list[int] = []
    for value in (target_lev, 8, 7, 6, 5, 4, 3, 2, 1):
        try:
            lev = int(value)
        except Exception:
            continue
        if lev < 1:
            continue
        if lev > target_lev:
            continue
        if lev not in candidates:
            candidates.append(lev)
    return candidates


async def _set_leverage_with_fallback(symbol: str, target_lev: int) -> int:
    """Set leverage, lowering it only when Binance rejects the requested value."""
    last_error: Exception | None = None
    for lev in _leverage_fallback_candidates(target_lev):
        try:
            await exchange.set_leverage(lev, symbol)
            if lev != target_lev:
                logger.warning(
                    "⚠️ LEVERAGE_FALLBACK %s: requested %dx, using %dx after Binance rejected higher leverage",
                    symbol,
                    target_lev,
                    lev,
                )
            return lev
        except Exception as exc:
            last_error = exc
            if _is_invalid_leverage_error(exc) and lev > 1:
                logger.warning("⚠️ LEVERAGE_RETRY %s: %dx invalid (%s)", symbol, lev, exc)
                continue
            raise
    if last_error:
        raise last_error
    return target_lev


def _amount_for_leverage(symbol: str, usd: float, lev: int, price: float) -> float:
    raw_amount = usd * lev / price
    try:
        return float(exchange.amount_to_precision(symbol, raw_amount))
    except Exception:
        return round(raw_amount, 6)


def _amount_passes_market_minimums(symbol: str, amount: float, price: float) -> tuple[bool, str]:
    try:
        mkt = exchange.markets.get(symbol) or {}
        lims = mkt.get("limits") or {}
        min_qty = float((lims.get("amount") or {}).get("min") or 0)
        min_notional = float((lims.get("cost") or {}).get("min") or 0)
        if min_qty > 0 and amount < min_qty:
            return False, f"amount {amount:.8f} < min_qty {min_qty:.8f}"
        if min_notional > 0 and amount * price < min_notional:
            return False, f"notional {amount * price:.4f} < min_notional {min_notional:.4f}"
    except Exception as exc:
        logger.debug("fallback min-check %s: %s", symbol, exc)
    return True, ""


async def _ot_entry_execution_guard(symbol: str, side: str, ref_price: float) -> Optional[str]:
    if not PRODUCTION_GUARD_ENABLED or not PROD_ENTRY_EXEC_GUARD_ENABLED or TRAINING_MODE:
        return None
    if ref_price <= 0:
        return "entry_exec_guard:bad_ref_price"

    bid, ask, age = _entry_book_snapshot(symbol)
    if bid <= 0 or ask <= 0 or ask < bid or age > PROD_ENTRY_TICK_MAX_AGE_SEC:
        bid, ask, age = await _refresh_entry_book_snapshot(symbol)

    if bid <= 0 or ask <= 0 or ask < bid:
        logger.warning("PROD_GUARD %s %s blocked: no executable bid/ask before entry", symbol, side)
        return "entry_exec_guard:no_bid_ask"
    if age > PROD_ENTRY_TICK_MAX_AGE_SEC:
        logger.warning(
            "PROD_GUARD %s %s blocked: stale bid/ask %.1fs > %.1fs",
            symbol, side, age, PROD_ENTRY_TICK_MAX_AGE_SEC,
        )
        return f"entry_exec_guard:stale_book_{age:.1f}s"

    mid = (bid + ask) / 2.0
    spread_pct = ((ask - bid) / mid * 100.0) if mid > 0 else 999.0
    if spread_pct > PROD_MAX_ENTRY_SPREAD_PCT:
        logger.warning(
            "PROD_GUARD %s %s blocked: spread %.3f%% > %.3f%% bid=%.8f ask=%.8f",
            symbol, side, spread_pct, PROD_MAX_ENTRY_SPREAD_PCT, bid, ask,
        )
        return f"entry_exec_guard:spread_{spread_pct:.3f}%"

    executable_price = ask if side == "LONG" else bid
    adverse_drift_pct = (
        (executable_price - ref_price) / ref_price * 100.0
        if side == "LONG"
        else (ref_price - executable_price) / ref_price * 100.0
    )
    adverse_drift_pct = max(0.0, adverse_drift_pct)
    if adverse_drift_pct > PROD_MAX_ENTRY_DRIFT_PCT:
        logger.warning(
            "PROD_GUARD %s %s blocked: adverse entry drift %.3f%% > %.3f%% ref=%.8f exec=%.8f",
            symbol, side, adverse_drift_pct, PROD_MAX_ENTRY_DRIFT_PCT, ref_price, executable_price,
        )
        return f"entry_exec_guard:drift_{adverse_drift_pct:.3f}%"

    return None


async def _ot_place_and_record(
    symbol: str, side: str, data: dict, sizing: dict,
    final_conf: float, entry_score: int, _adaptive_threshold: int,
    boosts: list, _local_regime: str, strategy_context: Optional[dict] = None,
) -> bool | str | None:
    """
    Place the order, handle bracket/emergency, save state, send notifications.
    Must be called INSIDE symbol_locks[symbol].
    """
    price  = sizing["price"]
    lev    = sizing["lev"]
    usd    = sizing["usd"]
    amount = sizing["amount"]
    sl     = sizing["sl"]
    tp     = sizing["tp"]
    _side_mult  = sizing["_side_mult"]
    _sym_base   = sizing["_sym_base"]
    strategy_context = strategy_context or {}
    effective_regime = strategy_context.get("regime") or current_regime

    global _free_margin_usdt, _free_margin_ts
    # Floor is 60. Below 60 is a hard block.
    if entry_score < 60:
        logger.info(f"🚫 [AMR Sizing] {symbol} {side} Score {entry_score} < 60 floor. Rejecting trade.")
        return "score_too_low"

    if time.time() - _free_margin_ts > 30:
        try:
            acc = await exchange.fetch_balance({"type": "future"})
            _free_margin_usdt = float(
                (acc.get("USDT") or {}).get("free")
                or acc.get("info", {}).get("availableBalance")
                or 0.0
            )
            _free_margin_ts = time.time()
        except Exception as _e:
            logger.debug("margin fetch: %s", _e)
    if _free_margin_usdt > 0 and _free_margin_usdt < usd * 1.1:
        logger.warning("⚠️ SKIP %s %s: free margin %.4f USDT < required %.4f USDT",
                       symbol, side, _free_margin_usdt, usd * 1.5)
        return

    # Shadow execution probe (observe-only)
    if (
        RUST_EXEC_SHADOW_ENABLED
        and rust_exec_shadow_execute is not None
        and random.random() <= max(0.0, min(1.0, RUST_EXEC_SHADOW_SAMPLE_RATE))
    ):
        shadow_req = {
            "idempotency_key": f"shadow:{symbol}:{side}:{int(time.time() * 1000)}",
            "symbol": symbol, "side": side, "qty": amount,
            "order_type": "MARKET", "price": price, "stop_loss": sl, "take_profit": tp,
            "client_order_id": f"py-shadow-{int(time.time())}",
            "meta": {"regime": current_regime, "local_regime": _local_regime, "score": str(entry_score)},
        }
        fire_and_forget(rust_exec_shadow_execute(
            shadow_req, addr=RUST_EXEC_SHADOW_ADDR,
            timeout_sec=RUST_EXEC_SHADOW_TIMEOUT_SEC, logger=logger,
        ))

    try:
        exec_guard_reason = await _ot_entry_execution_guard(symbol, side, price)
        if exec_guard_reason:
            return exec_guard_reason

        requested_lev = lev
        actual_lev = await _set_leverage_with_fallback(symbol, requested_lev)
        if actual_lev != requested_lev:
            fallback_amount = _amount_for_leverage(symbol, usd, actual_lev, price)
            ok, reason = _amount_passes_market_minimums(symbol, fallback_amount, price)
            if not ok:
                logger.warning("⚠️ SKIP %s %s: leverage fallback %dx→%dx makes amount invalid (%s)", symbol, side, requested_lev, actual_lev, reason)
                return "leverage_fallback_amount_invalid"
            logger.warning("⚠️ LEVERAGE_FALLBACK_SIZE %s %s: lev %dx→%dx amount %.8f→%.8f notional %.2f→%.2f", symbol, side, requested_lev, actual_lev, amount, fallback_amount, amount * price, fallback_amount * price)
            lev = actual_lev
            amount = fallback_amount

        # --- Confidence Sizing (Linear Interpolation) ---
        # Interpolate dynamically based on AMR_MIN_SCORE floor
        _min_score_floor = int(os.getenv("AMR_MIN_SCORE", "60"))
        _size_mult = max(0.3, min(1.0, (entry_score - _min_score_floor) / 25.0))
        amount = amount * _size_mult
        
        # Format amount to precision
        try:
            amount = float(exchange.amount_to_precision(symbol, amount))
        except Exception:
            amount = round(amount, 3)
        logger.info(f"⚖️ [AMR Sizing] {symbol} {side} Score {entry_score} -> Base Size Mult {_size_mult:.2f}x (Amount={amount})")

        # --- Entry Routing: Market (Rust/REST) or Pullback Limit ---
        order_side = "buy" if side == "LONG" else "sell"
        order_params = build_entry_order_params(side, sl, tp)

        # AMR Hybrid Entry logic (Variant 4)
        _hybrid_entry_enabled = os.getenv("AMR_HYBRID_ENTRY_ENABLED", "false").lower() in ("1", "true", "yes")
        if _hybrid_entry_enabled:
            _score_min = int(os.getenv("AMR_HYBRID_ENTRY_SCORE_MIN", "80"))
            _obi_min = float(os.getenv("AMR_HYBRID_ENTRY_OBI_MIN", "0.4"))
            _obi = obi_cache.get(symbol, 0.0)
            _obi_aligned = (_obi >= _obi_min) if side == "LONG" else (_obi <= -_obi_min)
            _score_aligned = (entry_score >= _score_min)
            
            if _score_aligned and _obi_aligned:
                _use_market_entry = True
                logger.info(
                    "[AMR Hybrid Entry] %s %s aligned (Score=%d>=%d, OBI=%.4f): using MARKET entry",
                    symbol, side, entry_score, _score_min, _obi
                )
            else:
                _use_market_entry = False
                logger.info(
                    "[AMR Hybrid Entry] %s %s NOT aligned (Score=%d, OBI=%.4f): using PULLBACK LIMIT entry",
                    symbol, side, entry_score, _obi
                )
        else:
            _use_market_entry = os.getenv("AMR_USE_MARKET_ENTRY", "false").lower() in ("1", "true", "yes")

        if _use_market_entry:
            logger.info(f"⚡ [AMR Market] Placing MARKET order for {symbol} {side} @ ~{price:.4f}")
            try:
                order = await create_order_fast(
                    symbol=symbol, order_type="market",
                    side=order_side, amount=amount,
                    params=order_params
                )
            except Exception as _e:
                logger.warning(f"⚠️ [AMR Market] Error for {symbol}: {_e}")
                return f"market_error:{_e}"
            target_price = price  # market fills at current price
            bracket_failed = bool(order.get("_bracket_failed"))
        else:
            if _hybrid_entry_enabled:
                timeout_min = int(os.getenv("AMR_HYBRID_ENTRY_TTL_MIN", "2"))
            else:
                timeout_min = int(os.getenv("AMR_PULLBACK_TIMEOUT_MIN", "15"))
                
            atr = float(data.get("atr") or 0.0)

            # MM Trap Bypass: Place order near structural liquidity pool
            swing_low = strategy_context.get("swing_low")
            swing_high = strategy_context.get("swing_high")

            _hybrid_pullback = os.getenv("AMR_HYBRID_ENTRY_PULLBACK_ATR")
            if _hybrid_entry_enabled and _hybrid_pullback:
                pullback_atr = float(_hybrid_pullback)
            else:
                pullback_atr = float(os.getenv("AMR_PULLBACK_ATR", "0.5"))
            max_pullback_atr = float(os.getenv("AMR_PULLBACK_MAX_ATR", "1.5"))

            target_price = None
            if side == "LONG" and swing_low and swing_low > 0:
                if price - swing_low <= atr * max_pullback_atr:
                    target_price = swing_low + (atr * 0.1)
                else:
                    logger.info(f"🔍 [AMR Pullback] Swing low {swing_low:.4f} too far from {price:.4f} (>{max_pullback_atr} ATR), using ATR pullback")
            elif side == "SHORT" and swing_high and swing_high > 0:
                if swing_high - price <= atr * max_pullback_atr:
                    target_price = swing_high - (atr * 0.1)
                else:
                    logger.info(f"🔍 [AMR Pullback] Swing high {swing_high:.4f} too far from {price:.4f} (>{max_pullback_atr} ATR), using ATR pullback")

            if target_price is None:
                target_price = price - atr * pullback_atr if side == "LONG" else price + atr * pullback_atr

            try:
                logger.info(f"🕒 [AMR Pullback] Placing Limit order for {symbol} {side} at {target_price:.4f} (Timeout: {timeout_min}m)")
                limit_params = dict(order_params)
                limit_params["price"] = target_price

                order = await create_order_fast(
                    symbol=symbol, order_type="limit",
                    side=order_side, amount=amount,
                    params=limit_params
                )
            except Exception as _e:
                logger.warning(f"⚠️ [AMR Pullback] Error for {symbol}: {_e}")
                return f"limit_error:{_e}"
            bracket_failed = bool(order.get("_bracket_failed"))

        entry_price = float(order.get("price") or target_price)

        _pos_base: dict = {
            "side": side, "entry_price": entry_price, "amount": amount,
            "leverage": lev, "open_time": time.time(), "trail_sl": 0.0,
            "confidence": final_conf, "score": float(entry_score),
            "trend": effective_regime, "regime": effective_regime,
            "local_regime": _local_regime, "order_id": order.get("id", ""),
            "_entry_ref_price": target_price,
            "strategy": strategy_context.get("strategy", "base"),
            "strategy_version": strategy_context.get("strategy_version", "base_v8_3"),
            "_status": "OPEN" if _use_market_entry else "PENDING_LIMIT",
            "expires_at": None if _use_market_entry else time.time() + timeout_min * 60,
            "size_usd": round(entry_price * amount, 4),
            "_filters": {
                "side_mult": round(_side_mult, 2), "hour_utc": datetime.now(timezone.utc).hour,
                "regime": effective_regime, "local_regime": _local_regime,
                "rsi": round(data.get("rsi", 0), 1), "rvol": round(data.get("rvol", 0), 2),
                "whitelisted": _sym_base in SYMBOL_WHITELIST,
                "blacklisted": _sym_base in SYMBOL_BLACKLIST,
                **strategy_context.get("filters", {}),
            },
            "entry_features": build_features(
                symbol, side, effective_regime, final_conf,
                entry_score=entry_score, score_threshold=_adaptive_threshold,
                local_regime=_local_regime, entry_price=entry_price, sl=sl, tp=tp,
            ) | strategy_context.get("features", {}) | _amr_feature_audit_from_filters(
                strategy_context.get("filters", {}),
                {"score": float(entry_score)},
            ),
        }

        if bracket_failed:
            emergency_record = {**_pos_base, "sl": 0.0, "tp": 0.0, "_unprotected": True}
            positions[symbol] = emergency_record
            _bf_cooldown = max(COOLDOWN_SECONDS, 300)
            apply_symbol_cooldown(symbol, _bf_cooldown)
            partial_closed.pop(symbol, None)
            _sl_last_sent.pop(symbol, None)
            save_positions()
            alert = (
                f"🚨 EMERGENCY CLOSE {symbol} {side}\n"
                f"Entry filled @ {entry_price:.4f} but SL/TP placement FAILED.\n"
                f"Initiating immediate market exit to protect capital."
            )
            logger.error(alert)
            fire_and_forget(send_telegram(alert))
            _ec_task = asyncio.create_task(
                close_position(symbol, "bracket-setup-failed"),
                name=f"emergency_close_{symbol}",
            )
            def _ec_done(t: asyncio.Task):
                if not t.cancelled() and t.exception():
                    logger.error("emergency_close %s failed: %s", symbol, t.exception())
            _ec_task.add_done_callback(_ec_done)
            _background_tasks.add(_ec_task)
            _ec_task.add_done_callback(_background_tasks.discard)
            return "bracket_failed"

        pos_record = {**_pos_base, "sl": sl, "tp": tp}
        positions[symbol] = pos_record
        _sym_daily_trades[symbol] += 1
        cooldown_map[symbol] = time.time()
        partial_closed.pop(symbol, None)
        _sl_last_sent.pop(symbol, None)
        save_positions()

        if _use_market_entry:
            msg = (
                f"\u26a1 OPENED {symbol} {side}\n"
                f"Market @ {entry_price:.4f} | ${usd:.1f}x{lev} | SL={sl:.4f} TP={tp:.4f}\n"
                f"Score={entry_score} Conf={final_conf:.2f}\n"
                f"Boosts: {', '.join(boosts) if boosts else '-'}"
            )
        else:
            msg = (
                f"🕒 PENDING {symbol} {side}\n"
                f"Target={target_price:.4f} | ${usd:.1f}x{lev} | SL={sl:.4f}\n"
                f"Timeout: {int(os.getenv('AMR_PULLBACK_TIMEOUT_MIN', '15'))}m | Conf={final_conf:.2f}\n"
                f"Boosts: {', '.join(boosts) if boosts else '-'}"
            )
        logger.info(msg)
        fire_and_forget(send_telegram(msg))

        try:
            explanation = await gemini_trade_explanation(symbol, side, data, entry_score, boosts)
            if explanation:
                explain_msg = f"🤖 {symbol} {side}: {explanation}"
                logger.info(explain_msg)
                fire_and_forget(send_telegram(explain_msg))
        except Exception:
            pass
        return True

    except Exception as e:
        logger.error("Open %s %s: %s", symbol, side, e)
        return f"open_error:{type(e).__name__}:{e}"


async def open_trade(symbol: str, side: str, base_conf: float, regime_mult: float = 1.0,
                     entry_score: int = 0, _local_regime: str = "NORMAL", _adaptive_threshold: int = 0,
                     strategy_context: Optional[dict] = None):
    """
    IMPROVE-8: Orchestrator — delegates to _ot_guards, _ot_compute_sizing, _ot_place_and_record.
    Each helper has a single responsibility and can be tested independently.
    """
    async with symbol_locks[symbol]:
        rejection = await _ot_guards(symbol, side)
        if rejection:
            return

        _raw_data = latest_indicators.get(symbol)
        if not _raw_data:
            return
        data = dict(_raw_data)
        data["_symbol"] = symbol
        strategy_context = strategy_context or {}
        effective_regime = strategy_context.get("regime") or current_regime
        is_amr_strategy = str(strategy_context.get("strategy") or "").upper() == "AMR"

        if is_amr_strategy and os.getenv("AMR_SYNC_BASE_RVOL", "true").lower() in ("1", "true", "yes", "on"):
            _filters = strategy_context.get("filters") or {}
            _features = strategy_context.get("features") or {}
            _amr_rvol_raw = (
                strategy_context.get("amr_rvol")
                or _filters.get("amr_rvol")
                or _features.get("amr_rvol")
            )
            try:
                _amr_rvol = float(_amr_rvol_raw)
            except Exception:
                _amr_rvol = 0.0
            if _amr_rvol > 0:
                _base_rvol = data.get("rvol")
                data["base_rvol_before_amr_sync"] = _base_rvol
                data["rvol"] = _amr_rvol
                try:
                    if abs(float(_base_rvol or 0.0) - _amr_rvol) >= float(os.getenv("AMR_RVOL_SYNC_LOG_DELTA", "0.20")):
                        logger.info(
                            "[AMR RVOL SYNC] %s base_rvol=%.2f -> amr_rvol=%.2f for base filters",
                            symbol,
                            float(_base_rvol or 0.0),
                            _amr_rvol,
                        )
                except Exception:
                    pass

        allowed, boost, blocks, boosts = signal_engine.evaluate(symbol, side, data)
        final_conf = min(base_conf + boost, 1.0)
        if (
            not allowed
            and strategy_context.get("strategy") == "AMR"
            and entry_score >= int(os.getenv("AMR_BYPASS_WALL_MIN_SCORE", "80"))
            and float(data.get("rvol", 0.0) or 0.0) >= float(os.getenv("AMR_BYPASS_WALL_MIN_RVOL", "1.0"))
        ):
            wall_blocks = {"Ask wall", "Bid wall"}
            if any(b in wall_blocks for b in blocks):
                blocks = [b for b in blocks if b not in wall_blocks]
                boosts.append("AMR wall-bypass")
                allowed = not blocks

        logger.info(
            "TRADE_RESULT: sym=%s side=%s allowed=%s conf=%.2f blocks=[%s] boosts=[%s]",
            symbol, side, allowed, final_conf,
            "; ".join(blocks) if blocks else "-",
            "; ".join(boosts) if boosts else "-",
        )

        if not allowed:
            fire_and_forget(save_blocked_sample(
                symbol, side, blocks, score=entry_score, threshold=_adaptive_threshold,
            ))
            return

        _conf_threshold = confidence_threshold_for_side(side, effective_regime)
        if final_conf < _conf_threshold:
            logger.info("⚠️ LOW_CONF %s %s conf=%.2f < %.2f (%s)",
                        symbol, side, final_conf, _conf_threshold, effective_regime)
            return

        sizing = await _ot_compute_sizing(symbol, side, data, final_conf, regime_mult, _local_regime, strategy_context)
        if sizing is None:
            return

        return await _ot_place_and_record(
            symbol=symbol, side=side, data=data, sizing=sizing,
            final_conf=final_conf, entry_score=entry_score,
            _adaptive_threshold=_adaptive_threshold, boosts=boosts,
            _local_regime=_local_regime, strategy_context=strategy_context,
        )




async def update_trailing_stops():
    try:
        positions_to_evaluate = []
        async with positions_iter_lock:
            for symbol, pos in list(positions.items()):
                if pos.get("_status") == "PENDING_LIMIT":
                    continue
                data = latest_indicators.get(symbol)
                if not data: continue
                held_min = (time.time() - pos.get("open_time", time.time())) / 60
                if held_min > 10:
                    positions_to_evaluate.append({"symbol": symbol, "pos": pos, "data": data})

        if GEMINI_EXIT_ENABLED and positions_to_evaluate:
            symbols_to_gemini_close = await gemini_batch_exit_analysis(positions_to_evaluate)
        else:
            symbols_to_gemini_close = []
    except Exception as e:
        logger.error("Gemini batch exit error: %s", e)
        symbols_to_gemini_close = []

    async with positions_iter_lock:
        to_close = []
        for symbol, pos in list(positions.items()):
            if pos.get("_status") == "PENDING_LIMIT":
                continue
            data = latest_indicators.get(symbol)
            if not data or data.get("atr", 0) <= 0:
                continue

            if symbol in symbols_to_gemini_close:
                to_close.append((symbol, "gemini-exit"))
                continue

            # FIX-57/AMR: prefer fresh real-time mark price. For dynamically
            # added symbols, WS bridges may lag briefly after universe restart;
            # use a throttled REST fallback instead of trailing from stale candles.
            price = float(markprice_cache.get(symbol) or 0.0)
            mark_age = time.time() - float(markprice_ts.get(symbol) or 0.0)
            if price <= 0 or mark_age > 10:
                last_fetch = float(_trailing_price_fallback_ts.get(symbol) or 0.0)
                if time.time() - last_fetch > 10:
                    _trailing_price_fallback_ts[symbol] = time.time()
                    try:
                        ticker = await asyncio.wait_for(exchange.fetch_ticker(symbol), timeout=3)
                        rest_price = float(ticker.get("mark") or ticker.get("last") or ticker.get("close") or 0.0)
                        if rest_price > 0:
                            price = rest_price
                            markprice_cache[symbol] = rest_price
                            markprice_ts[symbol] = time.time()
                            logger.debug("Trailing price fallback %s mark=%.8f", symbol, rest_price)
                    except Exception as exc:
                        logger.debug("Trailing price fallback %s failed: %s", symbol, exc)
                if price <= 0:
                    price = float(data["price"])
            entry, atr = pos["entry_price"], data["atr"]

            # Calculate and save live price & unrealized PnL to positions dictionary
            amount = float(pos.get("amount") or 0.0)
            if price > 0 and entry > 0 and amount > 0:
                if pos["side"] == "LONG":
                    pnl_usd = (price - entry) * amount
                    pnl_pct = (price - entry) / entry * 100
                else:
                    pnl_usd = (entry - price) * amount
                    pnl_pct = (entry - price) / entry * 100
                pos["live_price"] = price
                pos["pnl_usd"] = pnl_usd
                pos["pnl_pct"] = pnl_pct

            # Check original SL/TP price levels — primary exit mechanism
            sl = pos.get("sl", 0.0)
            tp = pos.get("tp", 0.0)
            if pos["side"] == "LONG":
                if sl > 0 and price <= sl:
                    to_close.append((symbol, f"stop-loss@{sl:.4f}"))
                    continue
                if tp > 0 and price >= tp:
                    to_close.append((symbol, f"take-profit@{tp:.4f}"))
                    continue
            else:  # SHORT
                if sl > 0 and price >= sl:
                    to_close.append((symbol, f"stop-loss@{sl:.4f}"))
                    continue
                if tp > 0 and price <= tp:
                    to_close.append((symbol, f"take-profit@{tp:.4f}"))
                    continue

            pnl_pct = (
                (price - entry) / entry
                if pos["side"] == "LONG"
                else (entry - price) / entry
            )

            # We now batch gemini exit analysis outside this loop
            pass

            _pc_level = partial_closed.get(symbol, 0)
            _do_partial = None
            if pnl_pct >= PARTIAL_CLOSE_TRIGGER2 and _pc_level == 1:
                _do_partial = (PARTIAL_CLOSE_PCT2, 2, "L2")
            elif pnl_pct >= PARTIAL_CLOSE_TRIGGER and _pc_level == 0:
                _do_partial = (PARTIAL_CLOSE_PCT, 1, "L1")
            if _do_partial is not None:
                _pct, _new_level, _tag = _do_partial
                try:
                    pos_before_partial = dict(pos)
                    ps = "sell" if pos["side"] == "LONG" else "buy"
                    pa = round(pos["amount"] * _pct, 6)
                    partial_order = await create_order_fast(
                        symbol=symbol,
                        order_type="market",
                        side=ps,
                        amount=pa,
                        params=build_close_order_params(pos["side"]),
                    )
                    exit_price = float(partial_order.get("average") or partial_order.get("price") or price)
                    raw_pnl = (
                        (exit_price - entry) * pa
                        if pos_before_partial["side"] == "LONG"
                        else (entry - exit_price) * pa
                    )
                    est_fees = estimate_roundtrip_fees(entry, exit_price, pa)
                    realized_pnl = raw_pnl - est_fees
                    await record_realized_trade(
                        symbol,
                        pos_before_partial,
                        exit_price,
                        pa,
                        realized_pnl,
                        exit_reason=f"partial_{_tag.lower()}",
                    )
                    live_after_partial = await fetch_live_position(symbol)
                    if live_after_partial:
                        pos["side"] = live_after_partial["side"]
                        pos["amount"] = live_after_partial["amount"]
                        if live_after_partial["entry_price"] > 0:
                            pos["entry_price"] = live_after_partial["entry_price"]
                        positions[symbol] = normalize_position_state(pos)
                        save_positions()
                    else:
                        drop_local_position_state(symbol, "partial_close_flat")
                    if live_after_partial:
                        partial_closed[symbol] = _new_level
                    logger.info("📊 Partial close %s %s %.0f%% @ pnl=%.1f%% realized=%+.4f",
                                symbol, _tag, _pct * 100, pnl_pct * 100, realized_pnl)
                except Exception as e:
                    logger.error("PartialClose %s %s: %s", symbol, _tag, e)

            # Improvement 2: Breakeven & Trailing logic fix
            # Original code compared raw pnl_pct to 1.5 (which meant 150% move). Fixed to calculate in ATR units.
            atr_pct = atr / entry
            profit_atr = pnl_pct / atr_pct if atr_pct > 0 else 0.0
            trailing_ctx = _trailing_context(symbol, pos["side"], data, price, atr, profit_atr)
            if pnl_pct >= ATR_BREAKEVEN_TRIGGER * atr_pct:
                if TRAILING_FORCE_REST_ON_UPDATE:
                    try:
                        ticker = await asyncio.wait_for(exchange.fetch_ticker(symbol), timeout=2.5)
                        live_price = float(
                            (ticker.get("info") or {}).get("markPrice")
                            or ticker.get("mark")
                            or ticker.get("last")
                            or ticker.get("close")
                            or 0.0
                        )
                        if live_price > 0:
                            old_price = price
                            price = live_price
                            markprice_cache[symbol] = live_price
                            markprice_ts[symbol] = time.time()
                            pnl_pct = (
                                (price - entry) / entry
                                if pos["side"] == "LONG"
                                else (entry - price) / entry
                            )
                            if old_price > 0 and abs(price - old_price) / entry > 0.001:
                                logger.info(
                                    "Trailing price refresh %s %.8f→%.8f before SL update",
                                    symbol, old_price, price,
                                )
                    except Exception as exc:
                        logger.debug("Trailing forced price refresh %s failed: %s", symbol, exc)
                if pnl_pct < ATR_BREAKEVEN_TRIGGER * atr_pct:
                    continue
                profit_atr = pnl_pct / atr_pct if atr_pct > 0 else 0.0
                trailing_ctx = _trailing_context(symbol, pos["side"], data, price, atr, profit_atr)
                # 1. Protect profit earlier instead of waiting for full TP.
                breakeven_sl = entry * 1.0012 if pos["side"] == "LONG" else entry * 0.9988
                sl_epsilon = max(entry * 0.00005, 1e-6)
                desired_sl = None
                if pos["side"] == "LONG":
                    if pos.get("sl", 0.0) + sl_epsilon < breakeven_sl:
                        desired_sl = breakeven_sl
                else:
                    if pos.get("sl", 999999) - sl_epsilon > breakeven_sl:
                        desired_sl = breakeven_sl
                if desired_sl is not None:
                    accepted_sl = await _update_exchange_sl_order(
                        symbol, pos["side"], pos["amount"], desired_sl)
                    if accepted_sl is not None:
                        pos["sl"] = accepted_sl
                        save_positions()
                        logger.info("🛡️ Breakeven activated for %s %s @ %.8f", symbol, pos["side"], accepted_sl)
                        _log_trailing_gear(symbol, pos["side"], trailing_ctx, price, entry, atr, profit_atr)
                    else:
                        logger.warning("🛡️ Breakeven skipped for %s: exchange rejected SL %.8f; local SL unchanged",
                                       symbol, desired_sl)
                if pnl_pct >= ATR_TRAIL_TRIGGER * atr_pct:
                    # 2. Start trailing earlier to harvest profitable moves sooner.
                    trail_dist_mult = float(trailing_ctx.get("trail_mult") or ATR_TRAIL_DIST)
                    new_sl = (
                        price - atr * trail_dist_mult
                        if pos["side"] == "LONG"
                        else price + atr * trail_dist_mult
                    )
                    tsl = pos.get("trail_sl", 0.0)
                    current_sl = pos.get("sl", 0.0)
                    desired_trail_sl = None
                    if pos["side"] == "LONG":
                        if new_sl > max(tsl, current_sl) + sl_epsilon:
                            desired_trail_sl = new_sl
                    else:
                        ref_sl = min(tsl if tsl > 0 else current_sl, current_sl) if current_sl > 0 else tsl
                        if ref_sl <= 0 or new_sl < ref_sl - sl_epsilon:
                            desired_trail_sl = new_sl
                    if desired_trail_sl is not None:
                        _log_trailing_gear(symbol, pos["side"], trailing_ctx, price, entry, atr, profit_atr)
                        logger.info("[AMR TRAIL] %s %s mark=%.8g entry=%.8g atr=%.8g sl=%.8g mult=%.2f z=%.2f gear=%s",
                                    symbol, pos["side"], price, entry, atr, desired_trail_sl,
                                    trail_dist_mult, float(trailing_ctx.get("atr_zscore") or 0.0),
                                    trailing_ctx.get("gear"))
                        accepted_sl = await _update_exchange_sl_order(
                            symbol, pos["side"], pos["amount"], desired_trail_sl)
                        if accepted_sl is not None:
                            pos["trail_sl"] = accepted_sl
                            pos["sl"] = accepted_sl
                            save_positions()
                        else:
                            logger.warning("[AMR TRAIL] %s %s rejected by exchange; local trail unchanged (wanted %.8f)",
                                           symbol, pos["side"], desired_trail_sl)

                    tsl = pos.get("trail_sl", 0.0)
                    if tsl > 0:
                        if ((pos["side"] == "LONG"  and price <= tsl) or
                                (pos["side"] == "SHORT" and price >= tsl)):
                            to_close.append((symbol, f"trail@{tsl:.4f}"))

            # FIX-57: any position without SL/TP — close on 2% loss OR after configured max hold
            if sl == 0.0 and tp == 0.0:
                if pnl_pct <= -MAX_LOSS_NO_SL_PCT:
                    to_close.append((symbol, f"no-sl max-loss {pnl_pct:.2%}"))
                    continue
                if held_min > NO_SL_MAX_HOLD_MINUTES:
                    to_close.append((symbol, f"no-sl max-hold {held_min:.0f}min"))
                    continue

            held = (time.time() - pos.get("open_time", time.time())) / 3600
            if held >= MAX_POSITION_HOURS:
                to_close.append((symbol, f"max hold {held:.1f}h"))

        for sym, reason in to_close:
            await close_position(sym, reason)

        # Save positions to disk to sync live price and PnL to WebUI
        if len(positions) > 0:
            save_positions()


_reconciled_check_ts: float = 0.0
_RECONCILED_CHECK_INTERVAL = 120  # verify all positions every 2 minutes


async def _check_reconciled_positions():
    """Drop positions that no longer exist on the exchange (missed WS close event).
    FIX-58: now checks ALL positions, not just _reconciled ones, to catch ghost positions
    where the exchange closed a trade but the bot missed the WS notification.
    """
    global _reconciled_check_ts
    if time.time() - _reconciled_check_ts < _RECONCILED_CHECK_INTERVAL:
        return
    _reconciled_check_ts = time.time()
    async with positions_iter_lock:
        to_drop = []
        for sym, pos in list(positions.items()):
            if pos.get("_status") == "PENDING_LIMIT":
                if time.time() > pos.get("expires_at", float('inf')):
                    try:
                        async with symbol_locks[sym]:
                            live = await fetch_live_position(sym)
                            if live:
                                logger.info("♻️ PENDING_LIMIT %s actually filled — updating state", sym)
                                pos["_status"] = "OPEN"
                                pos["amount"] = float(live["positionAmt"])
                                save_positions()
                            else:
                                _ttl_price = latest_indicators.get(sym, {}).get("price", 0.0)
                                logger.warning(
                                    "⏳ PENDING_LIMIT %s expired and no live pos — removing state. Current price: %.4f (Entry ref: %.4f)",
                                    sym, _ttl_price, pos.get("entry_price", 0.0)
                                )
                                ttl_lag_cache[sym] = {"price": _ttl_price, "ts": time.time(), "side": pos.get("side", "")}
                                asyncio.create_task(cancel_symbol_orders(sym))
                                del positions[sym]
                                save_positions()
                    except Exception as e:
                        logger.debug("PENDING_LIMIT check error %s: %s", sym, e)
                continue
            try:
                async with symbol_locks[sym]:
                    live = await fetch_live_position(sym)
                if not live:
                    to_drop.append(sym)
                    logger.warning(
                        "👻 Ghost position %s not found on exchange — removing from state", sym
                    )
            except Exception as e:
                logger.debug("_check_reconciled %s: %s", sym, e)
        for sym in to_drop:
            pos = positions.get(sym, {})
            if not pos.get("_closing_recorded"):
                try:
                    _entry  = float(pos.get("entry_price") or 0)
                    _amount = float(pos.get("amount") or 0)
                    _exit_price = latest_indicators.get(sym, {}).get("price") or _entry
                    if _entry > 0 and _amount > 0:
                        _raw_pnl = (_exit_price - _entry) * _amount if pos.get("side") == "LONG" else (_entry - _exit_price) * _amount
                        _est_fees = estimate_roundtrip_fees(_entry, _exit_price, _amount)
                        _pnl = _raw_pnl - _est_fees
                        _outcome = "WIN" if _pnl > 0 else "LOSS"
                        _hold_minutes = (time.time() - float(pos.get("open_time") or time.time())) / 60
                        _pnl_pct, _pnl_r = compute_trade_outcome_metrics(pos, _entry, _exit_price, _amount, _pnl)
                        fire_and_forget(register_pnl(_pnl))
                        journal.record(sym, pos.get("side", "?"), _pnl, _outcome)
                        fire_and_forget(save_trade_sample(
                            sym, pos.get("side", "?"),
                            pos.get("entry_features") or build_features(sym, pos.get("side",""),
                                pos.get("trend", current_regime), pos.get("confidence", 0)),
                            _outcome, _pnl, exit_reason="ghost_removed",
                            hold_minutes=_hold_minutes,
                            pnl_pct=_pnl_pct,
                            pnl_r=_pnl_r,
                            entry_price=_entry,
                            exit_price=_exit_price,
                            amount=_amount,
                            gross_pnl=_raw_pnl,
                            fee=_est_fees,
                            close_source="reconcile_ghost_removed",
                        ))
                        logger.info(
                            "🔴 CLOSED(reconciled) %s %s | PnL:%+.2f exit≈%.8f hold=%.1fmin",
                            sym,
                            pos.get("side", "?"),
                            _pnl,
                            _exit_price,
                            _hold_minutes,
                        )
                        fire_and_forget(send_telegram(
                            f"🔴 CLOSED(reconciled) {sym} {pos.get('side', '?')} | PnL:{_pnl:+.2f}\n"
                            "Exchange already flat; local state reconciled"
                        ))
                        if _pnl <= 0:
                            apply_symbol_cooldown(sym, MIN_LOSS_COOLDOWN)
                            _sym_loss_streak[sym] += 1
                except Exception as _ge:
                    logger.warning("Ghost record failed %s: %s", sym, _ge)
            drop_local_position_state(sym, "reconciled_ghost")
            fire_and_forget(send_telegram(f"🔄 Reconciled closed position: {sym} (not on exchange)"))


async def position_monitor_task():
    """FIX-57: Dedicated real-time position monitor — runs every 0.5s, independent from scan."""
    while True:
        try:
            await _check_reconciled_positions()
            await update_trailing_stops()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error("PositionMonitor error: %s\n%s", e, traceback.format_exc())
        await asyncio.sleep(0.5)



# ==================== SCAN HELPERS ====================

def _apply_direction_filters(
    symbol: str,
    is_long: bool,
    is_short: bool,
    d: dict,
    htf: dict,
    macro: dict,
    delta: float,
    current_regime: str,
    score_long_trigger: bool,
    short_score_raw: int,
) -> tuple:
    """
    Detect local market regime and apply all inline direction filters.

    Returns:
        (is_long, is_short, trend_long, trend_short,
         local_regime, regime_mult, adaptive_threshold)
    """
    local_regime = detect_local_regime(d, htf, delta)

    # STRONG_TREND: block counter-direction entries, prefer aligned side
    if local_regime in ("STRONG_TREND", "STRONG_BULLISH"):
        if d.get("rsi", 50) > LOCAL_REGIME_STRONG_TREND_RSI:
            if is_short:
                logger.info("🚫 SHORT disabled %s — local %s bull", symbol, local_regime)
                is_short = False
        else:
            if is_long:
                logger.info("🚫 LONG disabled %s — local %s bear", symbol, local_regime)
                is_long = False
    elif local_regime == "STRONG_BEARISH":
        if is_long:
            logger.info("🚫 LONG disabled %s — local STRONG_BEARISH", symbol)
            is_long = False

    # Adaptive position size multiplier
    if local_regime == "CHOP":
        regime_mult = CHOP_SIZE_MULT
    elif local_regime in ("STRONG_TREND", "STRONG_BULLISH", "STRONG_BEARISH"):
        regime_mult = TREND_SIZE_MULT
    else:
        regime_mult = 1.0

    # Adaptive entry threshold
    if local_regime in ("STRONG_TREND", "STRONG_BULLISH", "STRONG_BEARISH"):
        adaptive_threshold = AI_SCORE_THRESHOLD_STRONG_TREND
    elif local_regime == "CHOP":
        adaptive_threshold = AI_SCORE_THRESHOLD_CHOP
    else:
        adaptive_threshold = AI_SCORE_THRESHOLD_NORMAL

    # FIX-47: LONG knife catch filter
    if is_long:
        try:
            macro_rsi = macro.get("rsi", 50) if _htf_is_valid(macro) else 50
            macd_ok   = d.get("macd_hist", 0) >= 0
            macro_ok  = macro_rsi > 38
            delta_ok  = delta > -0.5
            if not delta_ok and not (macd_ok and macro_ok):
                logger.info(
                    "🚫 LONG blocked %s — knife catch (delta=%.2f macd=%+.5f macro_rsi=%.1f)",
                    symbol, delta, d.get("macd_hist", 0), macro_rsi,
                )
                is_long = False
        except Exception as e:
            logger.error("LONG filter error %s: %s", symbol, e)
            is_long = False

    # FIX-49: SHORT counter-trend filter
    if is_short:
        try:
            macro_rsi = macro.get("rsi", 50) if _htf_is_valid(macro) else 50
            macd_ok   = d.get("macd_hist", 0) <= 0
            macro_ok  = macro_rsi < 52
            delta_ok  = delta < -0.3
            _short_score_strong = short_score_raw >= 40
            if not delta_ok and not (macd_ok and macro_ok) and not _short_score_strong:
                logger.info(
                    "🚫 SHORT blocked %s — counter-trend (delta=%.2f macd=%+.5f macro_rsi=%.1f)",
                    symbol, delta, d.get("macd_hist", 0), macro_rsi,
                )
                is_short = False
        except Exception as e:
            logger.error("SHORT filter error %s: %s", symbol, e)
            is_short = False

    # Trend continuation: SHORT по тренду без RSI/score trigger
    trend_short = (
        not is_long
        and not is_short
        and d.get("macd_hist", 0) < 0
        and htf.get("macd_hist", 0) < 0
        and current_regime in ("BEARISH", "STRONG_BEARISH")
        and d.get("aggression_ratio", 0.5) < 0.35
        and delta < -0.3
        and d.get("rvol", 0) > 0.8
    )

    # Trend continuation: LONG по тренду без RSI/score trigger
    trend_long = (
        not is_long
        and not is_short
        and d.get("macd_hist", 0) > 0
        and htf.get("macd_hist", 0) > 0
        and current_regime in ("BULLISH", "STRONG_BULLISH")
        and d.get("aggression_ratio", 0.5) > 0.6
        and d.get("rsi", 0) > 60
        and d.get("rvol", 0) > 1.2
    )

    # BULLISH HTF RSI overbought block
    if is_long and current_regime in ("BULLISH", "STRONG_BULLISH") and htf.get("rsi", 0) > 65:
        logger.info("\U0001f6ab LONG blocked %s — BULLISH regime but RSI_HTF=%.1f>65 (overbought)",
                    symbol, htf.get("rsi", 0))
        is_long = False

    # SIDEWAYS SHORT: WR=15% → always negative EV, block completely
    # SIDEWAYS LONG:  WR=45% + R:R=2.33 → EV=+0.50, allow with strict filters
    if is_short and current_regime == "SIDEWAYS":
        logger.info("\U0001f6ab SIDEWAYS SHORT blocked %s — WR=15%% (negative EV)", symbol)
        is_short = False

    # HTF RSI <44: bearish higher-timeframe structure (WR~22%)
    if is_long and _htf_is_valid(htf):
        _htf_rsi = htf.get("rsi", 50)
        if _htf_rsi < 44:
            logger.info("\U0001f6ab LONG blocked %s — HTF RSI=%.1f<44 (bearish HTF, WR~22%%)",
                        symbol, _htf_rsi)
            is_long = False

    # BEARISH/STRONG_BEARISH regime: LONGs have WR=0-20%
    if is_long and current_regime in ("BEARISH", "STRONG_BEARISH"):
        logger.info("\U0001f6ab LONG blocked %s — %s regime (dataset: WR=0-20%%)",
                    symbol, current_regime)
        is_long = False

    # LONG_RSI_MIN: knife catch at low RSI
    if is_long and d.get("rsi", 50) < LONG_RSI_MIN:
        logger.info("\U0001f6ab LONG blocked %s — RSI=%.1f < %d (knife catch)",
                    symbol, d.get("rsi", 50), LONG_RSI_MIN)
        is_long = False

    # SIDEWAYS strict: 63.5% of SIDEWAYS trades were noise
    if (is_long or is_short) and current_regime == "SIDEWAYS":
        _sw_rvol   = d.get("rvol", 0.0)
        _sw_ml     = predict_ml_proba(d, "LONG" if is_long else "SHORT", symbol)
        _sw_rvol_ok = SIDEWAYS_RVOL_MIN <= _sw_rvol <= SIDEWAYS_RVOL_MAX
        _sw_ml_ok   = _sw_ml >= SIDEWAYS_MIN_ML_CONF
        if not _sw_rvol_ok or not _sw_ml_ok:
            logger.info(
                "\U0001f6ab SIDEWAYS_STRICT %s %s — rvol=%.2f (%s) ml=%.2f (%s)",
                symbol, "LONG" if is_long else "SHORT",
                _sw_rvol, "OK" if _sw_rvol_ok else f"need {SIDEWAYS_RVOL_MIN}-{SIDEWAYS_RVOL_MAX}",
                _sw_ml, "OK" if _sw_ml_ok else f"need >={SIDEWAYS_MIN_ML_CONF}",
            )
            is_long = False
            is_short = False

    # SHORT quality filter
    if is_short:
        rvol_now = d.get("rvol", 0.0)
        if delta > 0.3:
            logger.info("\U0001f6ab SHORT blocked %s — delta=%.2f>0.3 (bullish flow)", symbol, delta)
            is_short = False
        if is_short and rvol_now < RVOL_MIN_THRESHOLD:
            logger.info("\U0001f6ab SHORT blocked %s — rvol=%.2f<%.1f (no volume)", symbol, rvol_now, RVOL_MIN_THRESHOLD)
            is_short = False
        if is_short and current_regime in ("BULLISH", "STRONG_BULLISH"):
            logger.info("\U0001f6ab SHORT blocked %s — BULLISH regime (dataset WR=0%%)", symbol)
            is_short = False

    return is_long, is_short, trend_long, trend_short, local_regime, regime_mult, adaptive_threshold


# ==================== SCAN ====================
async def scan_signals():
    global _scan_counter
    _scan_counter += 1

    if _scan_counter % CANDLE_LOG_INTERVAL == 0:
        counts = {
            s.split("/")[0]: (
                f"{len(ohlcv_cache.get(s, []))}/"
                f"{len(ohlcv_htf_cache.get(s, []))}"
            )
            for s in SYMBOLS
        }
        logger.info(
            "CANDLE_COUNTS: %s",
            " | ".join(f"{k}={v}" for k, v in counts.items()),
        )

    _current_hour_utc = datetime.now(timezone.utc).hour

    for symbol in SYMBOLS:
        # FIX-60: Symbol blacklist filter
        _sym_base = symbol.split("/")[0].replace("1000", "").upper()
        if _sym_base in SYMBOL_BLACKLIST:
            continue

        # FIX-60: Blocked hours filter
        if _current_hour_utc in BLOCKED_HOURS_UTC:
            if _scan_counter % 60 == 1:  # log once per ~10 min
                logger.info("🕐 HOUR_BLOCK — UTC hour %d is blocked, skipping all signals", _current_hour_utc)
            continue

        d = latest_indicators.get(symbol)
        if not d:
            raw = len(ohlcv_cache.get(symbol, []))
            if _scan_counter <= 10 or _scan_counter % 10 == 0:
                logger.info("⏳ %s no indicators (raw=%d)", symbol, raw)
            continue

        htf       = latest_indicators_htf.get(symbol, {})
        delta     = _get_tick_delta(symbol)
        htf_valid = _htf_is_valid(htf)

        # Enrich PA using HTF candles (15m) — LTF (10s) swings are too noisy
        if d.get("_htf_pa_pending"):
            htf_ohlcv = ohlcv_htf_cache.get(symbol, [])
            if len(htf_ohlcv) >= 10:
                htf_h = np.array([float(c[2]) for c in htf_ohlcv], dtype=float)
                htf_l = np.array([float(c[3]) for c in htf_ohlcv], dtype=float)
                htf_c = np.array([float(c[4]) for c in htf_ohlcv], dtype=float)
                htf_atr = htf.get("atr") or d.get("atr", 0)
                d["pa"] = detect_price_action(htf_h, htf_l, htf_c, htf_atr, lookback=40)
            d.pop("_htf_pa_pending", None)

        _pa = d.get("pa", {})
        _pa_str = ""
        if _pa.get("sweep_long"):  _pa_str += "SWEEP_LONG "
        if _pa.get("sweep_short"): _pa_str += "SWEEP_SHORT "
        if _pa.get("bos_long"):    _pa_str += "BOS_LONG "
        if _pa.get("bos_short"):   _pa_str += "BOS_SHORT "
        _pa_bias = _pa.get("pa_bias", "")
        if not _pa_str and _pa_bias and _pa_bias != "NEUTRAL":
            _pa_str = f"bias:{_pa_bias}"
        _sw_h = _pa.get("swing_high", 0)
        _sw_l = _pa.get("swing_low", 0)
        _pa_detail = f"{_pa_str.strip() or 'none'}"
        if _sw_h and _sw_l:
            _pa_detail += f" SH={_sw_h:.4f} SL={_sw_l:.4f}"
        logger.info(
            "📊 %s | P=%.4f RSI=%.1f MACD=%+.6f ATR=%.4f RVOL=%.2f "
            "Agg=%.2f Δ=%+.2f Fund=%.5f | "
            "HTF RSI=%.1f valid=%s cnt=%d | "
            "uniq=%d | Pos=%s | %s | PA=[%s]",
            symbol,
            d["price"], d["rsi"], d["macd_hist"], d["atr"], d["rvol"],
            d.get("aggression_ratio", 0.5), delta,
            funding_cache.get(symbol, 0),
            htf.get("rsi", 0), htf_valid, htf.get("candle_count", 0),
            d["candle_count"],
            symbol in positions, current_regime,
            _pa_detail,
        )

        if symbol in positions:
            continue

        if time.time() < _bad_rsi_skip.get(symbol, 0):
            continue

        # IMPROVE-8: macro fetched once (htf already fetched above at line ~4708, not repeated)
        macro   = latest_indicators_macro.get(symbol, {})
        rsi_now = d.get("rsi", 50.0)

        # Primary direction trigger: RSI OR high-quality weighted score.
        # This reduces over-dependence on RSI-only entries in trend/news conditions.
        long_score_raw, long_reasons_raw = compute_entry_score(d, htf, delta, "LONG")
        short_score_raw, short_reasons_raw = compute_entry_score(d, htf, delta, "SHORT")
        score_long_trigger = (
            long_score_raw >= RULE_BASE_SCORE_MIN
            and long_score_raw >= short_score_raw + RULE_BASE_SCORE_GAP
        )
        score_short_trigger = (
            short_score_raw >= RULE_BASE_SCORE_MIN
            and short_score_raw >= long_score_raw + RULE_BASE_SCORE_GAP
        )

        # RSI reversal confirmation — требуем не просто RSI < порог,
        # но и что RSI начинает разворачиваться (уменьшает "ловлю ножей").
        # LONG: RSI < RSI_LONG И RSI начинает расти (rsi_prev > rsi — разворот вверх)
        # SHORT: RSI > RSI_SHORT И RSI начинает падать
        # Исключение: score_trigger bypass — высокий score уже означает качественный сигнал.
        rsi_prev = d.get("rsi_prev", rsi_now)
        rsi_turning_up   = rsi_now > rsi_prev + 0.5   # RSI растёт хотя бы на 0.5 пункта
        rsi_turning_down = rsi_now < rsi_prev - 0.5   # RSI падает хотя бы на 0.5 пункта

        rsi_long_trigger  = (rsi_now < RSI_LONG) and rsi_turning_up
        rsi_short_trigger = (rsi_now > RSI_SHORT) and rsi_turning_down

        is_long   = rsi_long_trigger or score_long_trigger
        is_short  = rsi_short_trigger or score_short_trigger

        # Resolve rare tie/conflict if both directions become true.
        if is_long and is_short:
            if long_score_raw > short_score_raw:
                is_short = False
            elif short_score_raw > long_score_raw:
                is_long = False

        # === SCAN HELPER: regime detection + all direction filters ===
        (is_long, is_short, trend_long, trend_short,
         local_regime, regime_mult, adaptive_threshold) = _apply_direction_filters(
            symbol=symbol,
            is_long=is_long, is_short=is_short,
            d=d, htf=htf, macro=macro, delta=delta,
            current_regime=current_regime,
            score_long_trigger=score_long_trigger,
            short_score_raw=short_score_raw,
        )

        if not is_long and not is_short and not trend_short and not trend_long:
            continue

        if trend_long:
            side = "LONG"
        elif trend_short and not is_short:
            side = "SHORT"
        else:
            side = "LONG" if is_long else "SHORT"

        adaptive_threshold = score_threshold_for_side(side, int(adaptive_threshold))

        # FIX-60: SHORT bias при RSI 50-70 (лучший генератор прибыли — WR 61.3% при RSI 60-70)
        # Снижаем порог для SHORT в этом диапазоне чтобы больше таких сигналов проходило
        if side == "SHORT" and 50 <= d.get("rsi", 0) <= 70:
            adaptive_threshold = int(adaptive_threshold * SHORT_RSI_BIAS_THRESHOLD_MULT)

        # Use precomputed directional weighted score for the selected side.
        if side == "LONG":
            entry_score, score_reasons = long_score_raw, long_reasons_raw
        else:
            entry_score, score_reasons = short_score_raw, short_reasons_raw

        # === IMPROVEMENT: FOMO Entry Block ===
        # Block obviously bad entries regardless of score
        try:
            rsi_now = d.get("rsi", 50)
            if side == "LONG" and rsi_now > 82 and delta > 0.85:
                logger.info(
                    "🚫 FOMO blocked %s LONG — RSI=%.1f delta=%.2f (overbought + extreme flow)",
                    symbol, rsi_now, delta,
                )
                continue
            if side == "SHORT" and rsi_now < 18 and delta < -0.85:
                logger.info(
                    "🚫 FOMO blocked %s SHORT — RSI=%.1f delta=%.2f (oversold + extreme flow)",
                    symbol, rsi_now, delta,
                )
                continue
        except Exception as e:
            logger.error("FOMO block error %s: %s", symbol, e)

        # ── MIRROR MODE: инвертируем сторону сделки ──────────
        original_side = side
        if MIRROR_MODE:
            side = "SHORT" if side == "LONG" else "LONG"

        # If MIRROR changed direction, align rule-score with final side.
        if side == "LONG":
            entry_score, score_reasons = long_score_raw, long_reasons_raw
        else:
            entry_score, score_reasons = short_score_raw, short_reasons_raw

        # === ML SCORE ===
        ml_proba = predict_ml_proba(d, side, symbol)
        ml_score_cache[symbol] = {"proba": round(ml_proba, 3), "side": side, "ts": time.time()}

        # === HYBRID RULE+ML GATE ===
        if HYBRID_SCORING_ENABLED:
            rule_norm = normalize_rule_score(entry_score)
            w_rule = max(0.0, min(HYBRID_RULE_WEIGHT, 1.0))
            w_ml = 1.0 - w_rule
            hybrid_score = (w_rule * rule_norm) + (w_ml * ml_proba)
            hybrid_threshold = hybrid_threshold_for_side(side, current_regime)
            if hybrid_score < hybrid_threshold:
                logger.info(
                    "⚠️  HYBRID_SKIP %s %s h=%.3f < %.3f (rule=%d/%.3f ml=%.3f w=%.2f/%.2f) [%s]",
                    symbol, side,
                    hybrid_score, hybrid_threshold,
                    entry_score, rule_norm, ml_proba,
                    w_rule, w_ml,
                    ", ".join(score_reasons) if score_reasons else "-",
                )
                fire_and_forget(save_near_sample(
                    symbol, side, int(hybrid_score * 100), int(hybrid_threshold * 100),
                ))
                continue
            logger.info(
                "✅ HYBRID_PASS %s %s h=%.3f >= %.3f (rule=%d/%.3f ml=%.3f w=%.2f/%.2f)",
                symbol, side,
                hybrid_score, hybrid_threshold,
                entry_score, rule_norm, ml_proba,
                w_rule, w_ml,
            )
        else:
            # Legacy pure rule-score gate
            if entry_score < adaptive_threshold:
                logger.info(
                    "⚠️  SCORE_SKIP %s %s score=%d < threshold=%d regime=%s [%s]",
                    symbol, side, entry_score, int(adaptive_threshold),
                    local_regime, ", ".join(score_reasons) if score_reasons else "-",
                )
                fire_and_forget(save_near_sample(
                    symbol, side, entry_score, int(adaptive_threshold),
                ))
                continue
            logger.info(
                "✅ SCORE_PASS %s %s score=%d threshold=%d regime=%s [%s]",
                symbol, side, entry_score, int(adaptive_threshold),
                local_regime, ", ".join(score_reasons),
            )

        # Optional hard ML floor (if explicitly enabled)
        if ML_FILTER_ENABLED and _ml_model is not None and ml_proba < ML_MIN_SCORE:
            logger.info(
                "🧠 ML_SKIP %s %s proba=%.2f < %.2f (filtered)",
                symbol, side, ml_proba, ML_MIN_SCORE,
            )
            continue

        # Анти-памп: не ловим хаи при слабом объёме
        weak_breakout = side == "LONG" and d.get("rsi", 0) > 85 and d.get("rvol", 0) < 1.5
        # Если импульс сильный — НЕ блокируем даже при high RSI
        if side == "LONG" and d.get("tick_delta", 0) > 0 and d.get("rvol", 0) > 1.5:
            weak_breakout = False
        if weak_breakout:
            logger.info("🚫 LONG blocked %s — weak breakout (rsi=%.1f rvol=%.2f)",
                        symbol, d.get("rsi", 0), d.get("rvol", 0))
            continue

        conf = risk_manager.confidence(d, current_regime, symbol)

        logger.info(
            "   ↳ ⚡ SIGNAL %s %s conf=%.2f score=%d ml=%.2f%s local=%s%s%s%s",
            symbol, side, conf, entry_score, ml_proba,
            "[🧠FILTER_OFF]" if not ML_FILTER_ENABLED else "",
            local_regime,
            " [TREND_LONG]"  if trend_long else "",
            " [TREND_SHORT]" if trend_short and not is_short else "",
            f" [MIRROR: {original_side}→{side}]" if MIRROR_MODE else "",
        )
        if local_regime == "CHOP" and d.get("rvol", 0) < 0.6:
            logger.info("CHOP_RVOL_SKIP %s rvol=%.2f<0.6", symbol, d.get("rvol", 0))
            continue

        # ── Claude AI signal validation ──
        if _claude is not None:
            try:
                _htf_d = latest_indicators_htf.get(symbol, {})
                _price = d.get("price", 0)
                _vwap  = d.get("vwap", 0)
                _atr   = d.get("atr", 0)
                _atr_avg = d.get("atr_avg", _atr) or _atr or 1.0
                _atr_ratio = round(_atr / _atr_avg, 3) if _atr_avg > 0 else 1.0
                _dist_vwap = round(abs(_price - _vwap) / _vwap, 4) if _vwap > 0 else 0.0
                _ms = market_structure_cache.get(symbol, {})
                _market_structure = _ms.get("pattern", _ms.get("structure", "unknown"))
                _claude_signal_data = {
                    "side": side,
                    "rsi": round(d.get("rsi", 50), 1),
                    "htf_rsi": round(_htf_d.get("rsi", 50), 1),
                    "delta": round(delta, 3),
                    "rvol": round(d.get("rvol", 1.0), 2),
                    "aggression": round(d.get("aggression_ratio", 0.5), 3),
                    "confidence": round(conf, 3),
                    "score": entry_score,
                    "ml_prob": round(ml_proba, 3),
                    "trend": current_regime,
                    "local_regime": local_regime,
                    "market_structure": _market_structure,
                    "entry_price": round(_price, 4),
                    "atr_ratio": _atr_ratio,
                    "distance_from_vwap": _dist_vwap,
                }
                _claude_valid, _claude_reason = await _claude.validate_signal(symbol, _claude_signal_data)
                if not _claude_valid:
                    logger.info("🤖 CLAUDE_REJECT %s %s — %s", symbol, side, _claude_reason)
                    continue
                logger.info("🤖 CLAUDE_ACCEPT %s %s — %s", symbol, side, _claude_reason)
            except Exception as _ce:
                logger.debug("Claude validation error %s: %s", symbol, _ce)

        await open_trade(symbol, side, conf, regime_mult, entry_score, _local_regime=local_regime, _adaptive_threshold=int(adaptive_threshold))


# ==================== HEALTH ====================
def _rolling_wr(n: int = 50) -> Optional[str]:
    """Read last N executed trades from dataset and return WR string, or None on error."""
    try:
        if not os.path.exists(DATASET_FILE):
            return None
        wins = losses = 0
        with open(DATASET_FILE, encoding="utf-8") as fh:
            lines = fh.readlines()
        executed = [
            json.loads(l) for l in reversed(lines)
            if l.strip() and '"type": "executed"' in l
        ]
        for rec in executed[:n]:
            if rec.get("outcome") == "WIN":
                wins += 1
            elif rec.get("outcome") == "LOSS":
                losses += 1
        total = wins + losses
        if total < 5:
            return None
        wr = wins / total
        flag = "" if wr >= 0.50 else ("⚠️" if wr >= 0.40 else "🚨")
        return f"{flag}WR{n}={wr:.0%}({wins}W/{losses}L)"
    except Exception:
        return None


async def health_check_task():
    while True:
        try:
            st  = await exchange.fetch_time()
            lag = int(time.time() * 1000) - st
            drift = _rolling_wr(50) or ""
            logger.info(
                "💚 HEALTH lag=%dms pos=%d/%d PnL=%+.2f regime=%s %s",
                lag, len(positions), MAX_OPEN_POSITIONS,
                daily_pnl, current_regime, drift,
            )
        except Exception as e:
            logger.error("Health: %s", e)
        await asyncio.sleep(60)


async def orphan_order_cleanup_task():
    """Periodically cancel open SL/TP orders for symbols that have no live position."""
    await asyncio.sleep(30)
    while True:
        try:
            cancelled = 0
            order_symbols = await _fetch_symbols_with_open_orders()
            scan_symbols = _dedupe_symbols(list(SYMBOLS) + list(order_symbols))
            for sym in scan_symbols:
                if sym in positions:
                    continue
                # Guard: verify no live exchange position before cancelling algo orders
                try:
                    live = await fetch_live_position(sym)
                    if live:
                        logger.debug("OrphanCleanup %s: live exchange position found — skipping algo cancel", sym)
                        continue
                except Exception as _e:
                    logger.debug("OrphanCleanup %s: fetch_live_position error — skipping: %s", sym, _e)
                    continue  # conservative: skip if we can't verify
                try:
                    n = await _cancel_all_algo_orders_for_symbol(sym)
                    cancelled += n
                    if n:
                        logger.info("🧹 Orphan algo orders cancelled: %s ×%d", sym, n)
                except Exception as e:
                    logger.debug("OrphanCleanup %s: %s", sym, e)
                if cancelled:
                    await asyncio.sleep(0.1)

            # Also cancel standard orders for orphan symbols
            for sym in scan_symbols:
                if sym in positions:
                    continue
                # Guard: verify no live exchange position before cancelling standard orders
                try:
                    live = await fetch_live_position(sym)
                    if live:
                        logger.debug("OrphanCleanup %s: live exchange position found — skipping order cancel", sym)
                        continue
                except Exception:
                    continue  # conservative: skip if we can't verify
                try:
                    orders = await exchange.fetch_open_orders(sym)
                    for o in orders:
                        try:
                            is_reduce_only = o.get("reduceOnly", False)
                            if not is_reduce_only and "info" in o:
                                is_reduce_only = str(o["info"].get("reduceOnly", "false")).lower() == "true"
                            
                            if not is_reduce_only:
                                ts = o.get("timestamp")
                                if ts:
                                    order_age = time.time() - (ts / 1000.0)
                                    if order_age < 600:
                                        logger.debug("OrphanCleanup %s: keeping entry order %s (age %.0fs < 600s)", sym, o["id"], order_age)
                                        continue

                            await exchange.cancel_order(o["id"], sym)
                            cancelled += 1
                        except Exception:
                            pass
                except Exception:
                    pass

            if cancelled:
                logger.info("🧹 Orphan cleanup total: cancelled %d orders", cancelled)
        except Exception as e:
            logger.error("OrphanCleanup error: %s", e)
        await asyncio.sleep(60)


async def bracket_health_task():
    """Periodically check that every active position has exchange-side SL and TP orders.
    If protection is missing (e.g. user manually cancelled orders, or bot crash),
    re-place ONLY the missing order using the effective SL (trail_sl if trailing has started).
    IMPORTANT: never cancel an existing good order just because its pair is missing.
    Uses Binance Algo/Conditional Order API for STOP_MARKET/TAKE_PROFIT_MARKET."""
    await asyncio.sleep(45)  # let startup finish first
    while True:
        try:
            for sym in list(positions.keys()):
                pos = positions.get(sym)
                if not pos or pos.get("_closing"):
                    continue
                if pos.get("_status") == "PENDING_LIMIT":
                    continue
                live_pos = await fetch_live_position(sym)
                if not live_pos:
                    await cancel_symbol_orders(sym)
                    if pos.get("_amr_slippage_guard") or pos.get("_closing_recorded"):
                        logger.warning("🧹 BracketHealth: %s no live exchange position — silent local cleanup", sym)
                        drop_local_position_state(sym, "bracket-health-no-live-silent")
                        continue
                    logger.warning("🧹 BracketHealth: %s no live exchange position — scheduling stale cleanup", sym)
                    asyncio.create_task(
                        close_position(sym, "bracket-health-no-live"),
                        name=f"stale_cleanup_{sym}",
                    )
                    continue
                sl = float(pos.get("sl") or 0.0)
                tp = float(pos.get("tp") or 0.0)
                side = pos.get("side", "LONG")

                # Fetch algo SL/TP orders for this symbol
                try:
                    sl_orders, tp_orders = await _fetch_algo_sl_tp(sym)
                except Exception as e:
                    logger.debug("BracketHealth fetch %s: %s", sym, e)
                    continue

                # Cancel duplicate SL/TP orders (keep only most recent = highest id)
                for group in (sl_orders, tp_orders):
                    if len(group) > 1:
                        group.sort(key=lambda x: int(x.get("id") or 0), reverse=True)
                        for extra in group[1:]:
                            await _cancel_algo_order(extra, sym)
                            logger.info("🧹 BracketHealth: cancelled duplicate %s for %s",
                                        _algo_order_type(extra), sym)

                if sl <= 0 or tp <= 0:
                    # Reconciled position: no sl/tp in local state.
                    has_exch_sl = bool(sl_orders)
                    has_exch_tp = bool(tp_orders)

                    if has_exch_sl and has_exch_tp:
                        # Both present — restore into local state
                        found_sl = _algo_trigger_price(sl_orders[0])
                        found_tp = _algo_trigger_price(tp_orders[0])
                        if found_sl > 0 and found_tp > 0:
                            positions[sym]["sl"] = found_sl
                            positions[sym]["tp"] = found_tp
                            save_positions()
                            logger.info(
                                "🛡️ BracketHealth: %s recovered SL=%.4f TP=%.4f from exchange orders",
                                sym, found_sl, found_tp,
                            )
                        continue

                    # Try to recover SL/TP from exchange orders (partial or none)
                    recovered_sl = _algo_trigger_price(sl_orders[0]) if has_exch_sl else 0.0
                    recovered_tp = _algo_trigger_price(tp_orders[0]) if has_exch_tp else 0.0

                    # Compute SL/TP from ATR if not found on exchange
                    entry_price = float(pos.get("entry_price") or 0)
                    ind = latest_indicators.get(sym, {})
                    atr_val = float(ind.get("atr") or 0)
                    cur_price = float(markprice_cache.get(sym) or entry_price)

                    if (not has_exch_sl or not has_exch_tp) and entry_price > 0 and atr_val > 0:
                        sl_mult = 2.0
                        tp_mult = 4.0
                        is_long = side.upper() in ("LONG", "BUY")
                        if not recovered_sl:
                            recovered_sl = entry_price - sl_mult * atr_val if is_long else entry_price + sl_mult * atr_val
                        if not recovered_tp:
                            recovered_tp = entry_price + tp_mult * atr_val if is_long else entry_price - tp_mult * atr_val

                        # Validate: SL must not already be breached by current price
                        sl_breached = (is_long and cur_price <= recovered_sl) or (not is_long and cur_price >= recovered_sl)
                        if sl_breached:
                            logger.error(
                                "🛡️ BracketHealth: %s reconciled — computed SL=%.4f already breached (price=%.4f) — emergency close",
                                sym, recovered_sl, cur_price,
                            )
                            fire_and_forget(send_telegram(
                                f"🚨 {sym} {side}: reconciled, SL level already breached — emergency close."
                            ))
                            asyncio.create_task(
                                close_position(sym, "bracket-health-sl-breached"),
                                name=f"emergency_close_{sym}",
                            )
                            continue

                        amount = float(pos.get("amount") or 0)
                        if amount > 0 and recovered_sl > 0 and recovered_tp > 0:
                            reprotect_params = {
                                "stopLoss":   {"triggerPrice": recovered_sl},
                                "takeProfit": {"triggerPrice": recovered_tp},
                                "positionSide": "BOTH",
                            }
                            bracket_ok = await _apply_bracket_orders(sym, side, amount, reprotect_params)
                            if bracket_ok:
                                positions[sym]["sl"] = recovered_sl
                                positions[sym]["tp"] = recovered_tp
                                save_positions()
                                logger.info(
                                    "🛡️ BracketHealth: %s re-protected SL=%.4f TP=%.4f (ATR-based, entry=%.4f)",
                                    sym, recovered_sl, recovered_tp, entry_price,
                                )
                                fire_and_forget(send_telegram(
                                    f"🛡️ {sym} {side}: re-placed protection after restart\n"
                                    f"SL={recovered_sl:.4f} TP={recovered_tp:.4f} (ATR-based)"
                                ))
                            else:
                                logger.error(
                                    "🛡️ BracketHealth: %s bracket re-placement FAILED — emergency close", sym,
                                )
                                fire_and_forget(send_telegram(
                                    f"🚨 {sym} {side}: failed to re-place SL/TP — emergency close."
                                ))
                                asyncio.create_task(
                                    close_position(sym, "bracket-health-reprotect-failed"),
                                    name=f"emergency_close_{sym}",
                                )
                        else:
                            logger.error(
                                "🛡️ BracketHealth: %s reconciled — insufficient data (amount=%.6f atr=%.4f) — emergency close",
                                sym, amount, atr_val,
                            )
                            fire_and_forget(send_telegram(
                                f"🚨 {sym} {side}: reconciled, no ATR/amount data — emergency close."
                            ))
                            asyncio.create_task(
                                close_position(sym, "bracket-health-no-protection"),
                                name=f"emergency_close_{sym}",
                            )
                    else:
                        # No ATR data and no exchange orders — emergency close
                        logger.error(
                            "🛡️ BracketHealth: %s reconciled position has no SL/TP and no ATR data — emergency close", sym,
                        )
                        fire_and_forget(send_telegram(
                            f"🚨 {sym} {side}: reconciled position has NO exchange protection!\n"
                            f"Closing position now."
                        ))
                        asyncio.create_task(
                            close_position(sym, "bracket-health-no-protection"),
                            name=f"emergency_close_{sym}",
                        )
                    continue

                # Use the more aggressive (protective) SL — trail_sl if trailing has started
                trail_sl = float(pos.get("trail_sl") or 0.0)
                if trail_sl > 0:
                    effective_sl = max(sl, trail_sl) if side == "LONG" else min(sl, trail_sl)
                else:
                    effective_sl = sl

                has_sl = len(sl_orders) >= 1
                has_tp = len(tp_orders) >= 1

                if has_sl and has_tp:
                    found_sl = _algo_trigger_price(sl_orders[0])
                    found_tp = _algo_trigger_price(tp_orders[0])
                    if found_sl > 0 and found_tp > 0 and (
                        abs(found_sl - sl) > 1e-9 or abs(found_tp - tp) > 1e-9
                    ):
                        positions[sym]["sl"] = found_sl
                        positions[sym]["tp"] = found_tp
                        save_positions()
                        logger.info(
                            "🛡️ BracketHealth: %s synced local SL/TP from exchange SL=%.4f TP=%.4f",
                            sym, found_sl, found_tp,
                        )
                    continue  # exactly one of each — all good

                amount = float(pos.get("amount") or 0.0)
                if amount <= 0:
                    continue

                pos_side = side if POSITION_MODE_HEDGED else "BOTH"
                close_side_str = "sell" if side == "LONG" else "buy"
                base_params = {"positionSide": pos_side, "workingType": "MARK_PRICE"}
                if not POSITION_MODE_HEDGED:
                    base_params["reduceOnly"] = True

                # Place only the MISSING order — never cancel the existing good one
                if not has_sl:
                    logger.warning("🛡️ BracketHealth: %s SL missing — re-placing at %.4f (trail=%.4f)",
                                   sym, effective_sl, trail_sl)
                    try:
                        await exchange.create_order(
                            sym, "STOP_MARKET", close_side_str, amount,
                            params={**base_params, "stopPrice": effective_sl},
                        )
                        logger.info("🛡️ BracketHealth: %s SL restored at %.4f", sym, effective_sl)
                        _bracket_sl_fail_streak[sym] = 0  # reset on success
                    except Exception as e:
                        err_str = str(e)
                        _bracket_sl_fail_streak[sym] += 1
                        fail_streak = _bracket_sl_fail_streak[sym]
                        logger.error("🛡️ BracketHealth: %s SL re-placement FAILED (streak=%d): %s",
                                     sym, fail_streak, e)
                        if "-2021" in err_str or "immediately trigger" in err_str:
                            logger.error("🛡️ BracketHealth: %s SL -2021 — price past SL, initiating emergency close", sym)
                            fire_and_forget(send_telegram(
                                f"🚨 {sym} {side}: SL level {effective_sl:.4f} already passed!\n"
                                f"Exchange protection failed — closing position now."
                            ))
                            asyncio.create_task(
                                close_position(sym, "bracket-health-sl-missed"),
                                name=f"emergency_close_{sym}",
                            )
                        elif fail_streak >= 5:
                            logger.error(
                                "🛡️ BracketHealth: %s SL failed %d times in a row — emergency close to protect capital",
                                sym, fail_streak,
                            )
                            fire_and_forget(send_telegram(
                                f"🚨 {sym} {side}: SL placement failed {fail_streak}x in a row!\n"
                                f"No exchange protection — closing position to prevent uncontrolled loss."
                            ))
                            asyncio.create_task(
                                close_position(sym, "bracket-health-sl-persistent-fail"),
                                name=f"emergency_close_{sym}",
                            )
                else:
                    _bracket_sl_fail_streak[sym] = 0  # SL is present — reset streak

                if not has_tp:
                    logger.warning("🛡️ BracketHealth: %s TP missing — re-placing at %.4f", sym, tp)
                    try:
                        await exchange.create_order(
                            sym, "TAKE_PROFIT_MARKET", close_side_str, amount,
                            params={**base_params, "stopPrice": tp},
                        )
                        logger.info("🛡️ BracketHealth: %s TP restored at %.4f", sym, tp)
                    except Exception as e:
                        logger.error("🛡️ BracketHealth: %s TP re-placement FAILED: %s", sym, e)

                await asyncio.sleep(0.5)  # rate-limit between symbols
        except Exception as e:
            logger.error("BracketHealth error: %s", e)
        await asyncio.sleep(60)  # check every 60s — fast enough to catch failed SL updates


# ==================== MAIN ====================
async def main():
    _ff_semaphore_init()  # bounded semaphore for fire_and_forget tasks
    logger.info("=" * 65)
    logger.info("🤖 %s | training=%s testnet=%s mirror=%s", BOT_LABEL, TRAINING_MODE, USE_TESTNET, MIRROR_MODE)
    logger.info("   Pairs: %d | MaxPos: %d | SameDir: %d",
                len(SYMBOLS), MAX_OPEN_POSITIONS, MAX_SAME_DIRECTION)
    logger.info("   RSI L/S=%d/%d | threshold=%.2f | cooldown=%ds",
                RSI_LONG, RSI_SHORT, SIGNAL_THRESHOLD, COOLDOWN_SECONDS)
    logger.info("   ✅ FIX-SIDE: order_side='buy'/'sell'")
    for i, s in enumerate(SYMBOLS, 1):
        logger.info("   %2d. %s", i, s)
    logger.info("=" * 65)

    if not API_KEY or not API_SECRET:
        logger.warning("⚠️  No API keys!")

    load_positions()
    load_ml_scores()
    load_ml_model()
    load_journal_from_dataset()
    load_pnl_state()  # FIX-54: restore daily_pnl after restart

    if USE_TESTNET:
        try:
            exchange.enable_demo_trading(True)
            logger.info("🚀 DEMO mode")
        except Exception as e:
            logger.warning("Demo: %s", e)
    else:
        logger.info("💰 LIVE mode")

    await exchange.load_markets()
    logger.info("✅ Markets loaded (%d)", len(exchange.symbols))
    await refresh_position_mode()

    # ⚡ WS Order API — low-latency order placement
    global _ws_order_api
    if API_KEY and API_SECRET:
        _ws_order_api = BinanceWSOrderAPI(API_KEY, API_SECRET, testnet=USE_TESTNET)
        await _ws_order_api.connect()

    # FIX-45: сверка локального стейта с биржей — удаляет «призраков»
    await reconcile_positions()

    all_symbols = _dedupe_symbols([*SYMBOLS, *CORE_REFERENCE_SYMBOLS])

    logger.info("📥 Fetching initial candles for %d symbols...", len(all_symbols))
    for s in all_symbols:
        try:
            raw     = await exchange.fetch_ohlcv(s, TIMEFRAME,     limit=1000)
            raw_htf = await exchange.fetch_ohlcv(s, TIMEFRAME_HTF, limit=1000)
            raw_macro = await exchange.fetch_ohlcv(s, TIMEFRAME_MACRO, limit=1000)
            ohlcv_cache[s]     = _insert_candles(_ohlcv_raw[s],     raw)
            ohlcv_htf_cache[s] = _insert_candles(_ohlcv_htf_raw[s], raw_htf)
            ohlcv_macro_cache[s] = _insert_candles(_ohlcv_macro_raw[s], raw_macro)
            ind     = calculate_indicators(ohlcv_cache[s])
            ind_htf = calculate_indicators(ohlcv_htf_cache[s])
            ind_macro = calculate_indicators(ohlcv_macro_cache[s])
            if ind and not _is_bad_rsi(ind["rsi"]):
                ind["_updated_ts"] = time.time()
                latest_indicators[s] = ind
                logger.info("   ✅ %-22s RSI=%.1f ATR=%.4f uniq=%d",
                            s, ind["rsi"], ind["atr"], ind["candle_count"])
            else:
                logger.warning("   ⚠️ %-22s bad/flat data", s)
            if ind_htf and not _is_bad_rsi(ind_htf["rsi"]):
                ind_htf["_updated_ts"] = time.time()
                latest_indicators_htf[s] = ind_htf
            if ind_macro and not _is_bad_rsi(ind_macro["rsi"]):
                ind_macro["_updated_ts"] = time.time()
                latest_indicators_macro[s] = ind_macro
        except Exception as e:
            logger.error("Init %s: %s", s, e)
        await asyncio.sleep(0.05)  # небольшая задержка чтобы не флудить REST

    await send_telegram(
        f"🚀 {BOT_LABEL}\n"
        f"{'DEMO' if USE_TESTNET else 'LIVE'} | {len(SYMBOLS)} пар (вкл. BTC)\n"
        f"RSI: L<{RSI_LONG} S>{RSI_SHORT} | cd={COOLDOWN_SECONDS}s\n"
        f"MaxPos={MAX_OPEN_POSITIONS} | Training={TRAINING_MODE}\n"
        f"RVOL_MIN={RVOL_MIN_THRESHOLD} | BTC: ${BTC_TRADE_USD} x{BTC_LEVERAGE}\n"
        f"🔄 MIRROR MODE: {'ON — LONG→SHORT, SHORT→LONG' if MIRROR_MODE else 'OFF'}"
    )

    # Filter to symbols actually available on exchange to avoid BadSymbol spam
    valid_symbols = [s for s in all_symbols if s in exchange.markets]
    invalid = set(all_symbols) - set(valid_symbols)
    if invalid:
        logger.warning("⚠️ Symbols not in exchange.markets, skipping: %s", sorted(invalid))

    tasks = []
    for s in valid_symbols:
        tasks.append(asyncio.create_task(watch_ohlcv_task(s),     name=f"ohlcv_{s}"))
        tasks.append(asyncio.create_task(watch_ohlcv_htf_task(s), name=f"htf_{s}"))
        tasks.append(asyncio.create_task(watch_ohlcv_macro_task(s), name=f"macro_{s}"))
    if BASE_ORDERBOOK_WS_ENABLED:
        for s in SYMBOLS:
            if s not in exchange.markets:
                continue
            tasks.append(asyncio.create_task(watch_orderbook_task(s), name=f"ob_{s}"))
    else:
        logger.info("Base orderbook WS watchers disabled; AMR WebSocketEngine remains primary for live book ticker data")

    for s in SYMBOLS:
        if s not in exchange.markets:
            continue
        tasks.append(asyncio.create_task(watch_trades_task(s),    name=f"trades_{s}"))
        tasks.append(asyncio.create_task(watch_markprice_task(s), name=f"mark_{s}"))

    tasks += [
        asyncio.create_task(watch_funding_task(),     name="funding"),
        asyncio.create_task(watch_oi_task(),          name="oi"),
        asyncio.create_task(watch_liquidation_task(), name="liquidations"),
        asyncio.create_task(watch_positions_task(),   name="positions"),
        asyncio.create_task(resilient_task("patterns", pattern_update_task), name="patterns"),
        asyncio.create_task(resilient_task("ml", ml_update_task),           name="ml"),
        asyncio.create_task(resilient_task("equity", equity_logger.run),    name="equity"),
        asyncio.create_task(resilient_task("health", health_check_task),    name="health"),
        asyncio.create_task(resilient_task("pos_monitor", position_monitor_task), name="pos_monitor"),  # FIX-57
        asyncio.create_task(resilient_task("orphan_cleanup", orphan_order_cleanup_task), name="orphan_cleanup"),
        asyncio.create_task(resilient_task("bracket_health", bracket_health_task), name="bracket_health"),
    ]

    ai_session = aiohttp.ClientSession()
    global _gemini_session
    _gemini_session = ai_session
    tasks.append(asyncio.create_task(watch_ai_regime_task(ai_session), name="ai_regime"))
    tasks.append(asyncio.create_task(
        resilient_task("gemini_weights", gemini_weight_update_task), name="gemini_weights"
    ))

    # ── Claude AI init ──
    global _claude
    if _CLAUDE_MODULE_OK and ANTHROPIC_API_KEY and CLAUDE_SIGNAL_VALIDATION:
        try:
            _claude = _ClaudeIntegrationClass(enable_ai=True)
            logger.info("🤖 Claude AI signal validation ENABLED")
        except Exception as _ce:
            logger.warning("⚠️  Claude init failed: %s", _ce)
            _claude = None
    else:
        if not _CLAUDE_MODULE_OK:
            logger.info("ℹ️  Claude module not available (anthropic not installed?)")
        elif not ANTHROPIC_API_KEY:
            logger.info("ℹ️  Claude AI disabled — set ANTHROPIC_API_KEY env var to enable")

    def _on_done(t: asyncio.Task):
        if not t.cancelled() and t.exception():
            logger.error("🔥 Task [%s] crashed: %s\n%s",
                         t.get_name(), t.exception(),
                         "".join(traceback.format_exception(type(t.exception()), t.exception(), t.exception().__traceback__)))

    for t in tasks:
        t.add_done_callback(_on_done)

    try:
        counter = 0
        start_time = time.time()
        while True:
            if shutdown_requested:
                logger.info("Shutdown flag detected — exiting main loop")
                break
            reset_daily_pnl_if_needed()
            if not bot_stopped:
                try:
                    await scan_signals()
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.error("Scan error: %s\n%s", e, traceback.format_exc())
            else:
                if counter % 30 == 0:
                    logger.warning("🛑 Paused — loss limit")
            counter += 1
            # Progress output every 10 iterations
            if counter % 10 == 0:
                elapsed = time.time() - start_time
                logger.info(
                    "⏱ LOOP iter=%d | uptime=%.0fs | pos=%d | PnL=%.2f | regime=%s",
                    counter, elapsed, len(positions), daily_pnl, current_regime
                )
            if counter % 30 == 0:
                save_ml_scores()
            await asyncio.sleep(SCAN_INTERVAL_SEC)

    except (KeyboardInterrupt, asyncio.CancelledError):
        logger.info("Shutdown requested...")
    except Exception as e:
        logger.error("FATAL: %s\n%s", e, traceback.format_exc())
        await send_telegram(f"❌ FATAL: {e}")
    finally:
        logger.info("Shutting down...")
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await ai_session.close()
        if _ws_order_api:
            await _ws_order_api.close()
        await exchange.close()
        save_positions()
        save_ml_scores()
        logger.info("✅ Stopped.")


# ==================== ENTRY POINT ====================
if __name__ == "__main__":
    # ── Защита: прямой запуск v8.3 запрещён — используйте trading_bot_smc.py ──
    import sys as _sys_guard
    _smc_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "trading_bot_smc.py")
    if os.path.exists(_smc_path):
        print("=" * 60, file=_sys_guard.stderr)
        print("ОШИБКА: Прямой запуск trading_bot_v8_3.py ЗАПРЕЩЁН!", file=_sys_guard.stderr)
        print("Запустите: python3 trading_bot_smc.py", file=_sys_guard.stderr)
        print("Или через: ./Start.sh", file=_sys_guard.stderr)
        print("=" * 60, file=_sys_guard.stderr)
        _sys_guard.exit(1)
    # ── Single-instance lock ──────────────────────────────────────────────────
    # Используем fcntl.flock() на PID-файл: OS автоматически снимает блокировку
    # при завершении процесса (даже при kill -9 / краше), поэтому stale-lock
    # исключён. При попытке запустить второй экземпляр — сразу выходим.
    import fcntl as _fcntl
    _LOCK_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".bot.lock")
    _lock_fd = open(_LOCK_FILE, "w")
    try:
        _fcntl.flock(_lock_fd, _fcntl.LOCK_EX | _fcntl.LOCK_NB)
        _lock_fd.write(str(os.getpid()))
        _lock_fd.flush()
    except BlockingIOError:
        logger.error("❌ Бот уже запущен! Второй экземпляр НЕ будет стартовать.")
        logger.error("   Если это ошибка — удалите файл %s", _LOCK_FILE)
        _lock_fd.close()
        sys.exit(1)
    # ─────────────────────────────────────────────────────────────────────────

    def _handle_sigterm(signum, frame):
        global shutdown_requested, bot_stopped
        logger.info("Received SIGTERM — shutting down gracefully...")
        shutdown_requested = True
        # Stop new entries immediately while main() drains and closes resources.
        bot_stopped = True

    signal.signal(signal.SIGTERM, _handle_sigterm)

    def _ws_exception_handler(loop, context, _cancelled_error=_ASYNCIO_CANCELLED_ERROR):
        """FIX-55: Suppress CancelledError spam from CCXT WebSocket after_interrupt callback.
        This is a known ccxt <=4.5.x bug: when tasks are cancelled, after_interrupt
        calls .exception() on a CancelledTask which raises CancelledError.
        It's harmless — WebSocket connections are already closing.
        FIX-61: Suppress "Task was destroyed but it is pending!" — normal during shutdown.
        aiohttp ClientSession inside watch_markprice_task may not fully close before
        the event loop is torn down. This is cosmetic only, not a real error.
        """
        exc = context.get("exception")
        msg = str(context.get("message", ""))
        if isinstance(exc, _cancelled_error) and "after_interrupt" in msg:
            return  # suppress — not a real error
        if "Task was destroyed but it is pending" in msg:
            return  # suppress — harmless cleanup warning on shutdown
        if shutdown_requested and ("Unclosed client session" in msg or "Unclosed connector" in msg):
            return  # suppress shutdown-only aiohttp cleanup warnings
        loop.default_exception_handler(context)

    try:
        loop = asyncio.new_event_loop()
        loop.set_exception_handler(_ws_exception_handler)
        asyncio.set_event_loop(loop)
        loop.run_until_complete(main())
    except KeyboardInterrupt:
        logger.info("Stopped by user")
        save_positions()
        save_ml_scores()
    finally:
        # Дать aiohttp/ccxt время завершить cleanup коллбэки (connector.__del__ и т.д.)
        # Без этого event loop закрывается раньше, чем aiohttp успевает закрыть
        # внутренние сессии, что порождает "Unclosed client session" в ERROR логе.
        try:
            loop.run_until_complete(asyncio.sleep(0.5))
        except Exception:
            pass
        loop.close()
