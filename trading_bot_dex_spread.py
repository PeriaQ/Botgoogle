#!/usr/bin/env python3
"""
trading_bot_dex_spread.py
==========================
DEX/CEX Spread стратегия — overlay поверх trading_bot_v8_3.py
Заменяет AMR стратегию (trading_bot_v9_amr.py).

Архитектура идентична v9_amr:
  trading_bot_v8_3.py  ← базовый модуль (биржа, ордера, Telegram, PnL)
       ↑ importlib
  engine_context.py    ← EngineContext обёртка (как в v9_amr)
       ↑ использует
  trading_bot_dex_spread.py  ← этот файл (стратегия)
       ↑ запускает
  market_scanner.py    ← сканер рынка (DexScreener + on-chain + Jupiter)

Логика:
  1. market_scanner находит пары со спредом > порога
  2. spread > 0 (futures дороже DEX) → SHORT на Binance Futures
     spread < 0 (DEX дороже futures) → LONG на Binance Futures
  3. Открываем через _engine.open_trade()
  4. Мониторим спред on-chain каждую секунду
  5. Закрываем через _engine.close_trade() когда спред < SPREAD_CLOSE_PCT

Запуск:
  python trading_bot_dex_spread.py
"""

import importlib.util
import sys
import os
import asyncio
import time
import logging
import json
from datetime import datetime, timezone
import signal as _signal_module
import fcntl
import atexit
from typing import Any, Dict, List, Optional, cast

# ═══════════════════════════════════════════════════════════════
# ЗАГРУЗКА БАЗОВОГО МОДУЛЯ — точно как в v9_amr
# ═══════════════════════════════════════════════════════════════

_base_path = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "trading_bot_v8_3.py"
)
_spec = importlib.util.spec_from_file_location("trading_bot_v8_3", _base_path)
if _spec is None or _spec.loader is None:
    raise ImportError(f"Не удалось загрузить базовый модуль: {_base_path}")

_base = cast(Any, importlib.util.module_from_spec(_spec))
_spec.loader.exec_module(_base)

# EngineContext — точно как в v9_amr
from engine_context import EngineContext  # type: ignore
_engine = EngineContext(_base)

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# ═══════════════════════════════════════════════════════════════
# ЗАГРУЗКА MARKET SCANNER
# ═══════════════════════════════════════════════════════════════

try:
    import market_scanner as _ms
except ImportError as e:
    print(f"[DEX] КРИТИЧНО: market_scanner.py не найден: {e}")
    sys.exit(1)

# WebSocketEngine (опционально — как в v9_amr)
_HAS_WS_ENGINE = False
try:
    from websocket_engine import WebSocketEngine  # type: ignore
    _HAS_WS_ENGINE = True
except ImportError:
    pass

logger = logging.getLogger("bot")

# ═══════════════════════════════════════════════════════════════
# КОНФИГУРАЦИЯ
# ═══════════════════════════════════════════════════════════════

SPREAD_ENTRY_PCT  = float(os.getenv("DEX_SPREAD_ENTRY",  "0.005"))  # 0.5%  — вход
SPREAD_CLOSE_PCT  = float(os.getenv("DEX_SPREAD_CLOSE",  "0.001"))  # 0.1%  — выход
DEX_SL_PCT        = float(os.getenv("DEX_SL_PCT",        "0.025"))  # 2.5%  — страховочный SL
DEX_MAX_AGE_SEC   = int(os.getenv("DEX_MAX_AGE_SEC",     "600"))    # 10 мин — таймаут
DEX_SIZE_USD      = float(os.getenv("DEX_SIZE_USD",      "1.0"))   # размер позиции
DEX_LEVERAGE      = int(os.getenv("DEX_LEVERAGE",        "11"))      # плечо
DEX_MAX_POSITIONS = int(os.getenv("DEX_MAX_POSITIONS",   "3"))      # макс. позиций
DEX_MIN_LIQ_USD   = float(os.getenv("DEX_MIN_LIQ_USD",  "400000")) # мин. ликвидность DEX
DEX_SPREAD_STALE  = float(os.getenv("DEX_SPREAD_STALE",  "5.0"))   # макс. возраст DEX цены

REVERSE_STRATEGY  = os.getenv("DEX_REVERSE_STRATEGY", "0") == "1"
SPREAD_TP_PCT     = float(os.getenv("DEX_SPREAD_TP_PCT", "0.015"))

# ── Trailing Take-Profit ─────────────────────────────────────
DEX_TRAILING_ACTIVATE = float(os.getenv("DEX_TRAILING_ACTIVATE", "0.004"))  # 0.4% — включить trailing
DEX_TRAILING_CALLBACK = float(os.getenv("DEX_TRAILING_CALLBACK", "0.5"))    # 50%  — откат от пика
DEX_MIN_PROFIT_CLOSE  = float(os.getenv("DEX_MIN_PROFIT_CLOSE",  "0.001")) # 0.1% — мин. профит для выхода
# ── Тренд-фильтр ─────────────────────────────────────────────
DEX_TREND_BLOCK_PCT   = float(os.getenv("DEX_TREND_BLOCK_PCT",   "0.003")) # 0.3% — блокировать вход против тренда

# ── Paper trading ────────────────────────────────────────────
# DEX_PAPER_TRADING=1 → виртуальные ордера, реальные спреды
# Позволяет проверить стратегию без риска и без Binance API ключей
PAPER_TRADING = os.getenv("DEX_PAPER_TRADING", "0") == "1"

# Прописываем базовому модулю наши параметры
_base.TRADE_USD_BASE = DEX_SIZE_USD
_base.LEVERAGE       = DEX_LEVERAGE
_base.BTC_TRADE_USD  = DEX_SIZE_USD
_base.BTC_LEVERAGE   = DEX_LEVERAGE

# ═══════════════════════════════════════════════════════════════
# ГЛОБАЛЬНОЕ СОСТОЯНИЕ
# ═══════════════════════════════════════════════════════════════

# Открытые DEX/CEX позиции (наш трекер поверх _engine)
_dex_positions: Dict[str, Dict] = {}
_cooldowns: Dict[str, float] = {}  # symbol -> unlock_timestamp

_ws_engine:       Optional[Any] = None
_shutdown_requested              = False
_ms_session:      Optional[Any] = None   # Глобальная aiohttp сессия для Jupiter
_spread_history:  Dict[str, list] = {}   # symbol → [последние N значения спреда]

def _save_dex_state():
    if not PAPER_TRADING:
        try:
            with open("live_dex_positions.json", "w", encoding="utf-8") as f:
                import json
                json.dump(_dex_positions, f, ensure_ascii=False)
        except Exception as e:
            pass

# ═══════════════════════════════════════════════════════════════
# PAPER TRADING — виртуальный трекер позиций
# ═══════════════════════════════════════════════════════════════

class PaperTrader:
    """
    Виртуальный исполнитель ордеров для тестирования стратегии.

    Полностью заменяет _engine.open_trade() / _engine.close_trade().
    Торгует на реальных ценах из market_scanner, но без реальных ордеров.

    Метрики которые считает:
      - PnL каждой сделки (с учётом комиссии и плеча)
      - Win rate
      - Avg спред при входе / выходе
      - Причины закрытия (spread_closed / timeout / sl_hit)
    """

    TAKER_FEE = 0.0004   # 0.04% комиссия taker на Binance Futures

    def __init__(self):
        self._positions: Dict[str, Dict] = {}   # виртуальные позиции
        self._trades:    List[Dict]       = []   # история сделок
        self._total_pnl  = 0.0
        self._wins       = 0
        self._losses     = 0
        self._per_symbol_pnl: Dict[str, Dict] = {}

        try:
            if os.path.exists("testnet_pnl_state.json"):
                with open("testnet_pnl_state.json", "r", encoding="utf-8") as f:
                    data = json.load(f)
                if data.get("date") == datetime.now(timezone.utc).strftime("%Y-%m-%d"):
                    self._total_pnl = data.get("total_pnl", 0.0)
                    self._per_symbol_pnl = data.get("per_symbol", {})
                    # Estimate wins/losses from win_rate and total trades if not explicitly saved
                    # For simplicity, we just won't try to accurately restore wins/losses counts,
                    # but they are used for win_rate. Let's approximate or rely on existing CSV.
        except Exception as e:
            logger.error("[PAPER] Ошибка загрузки стейта: %s", e)

        self._dump_state()  # Clear/initialize positions state file on restart

    def has_position(self, symbol: str) -> bool:
        return symbol in self._positions

    async def open(self, symbol: str, side: str, entry_price: float,
                   spread: float, sl_price: float,
                   chain: str, version: str, pool_address: str = "", liquidity_usd: float = 0.0,
                   volume_24h: float = 0.0, dex_id: str = "", entry_dex_price: float = 0.0,
                   confirm_count: int = 0, btc_price: float = 0.0,
                   funding_rate: float = 0.0, bid_ask_ratio: float = 0.0,
                   trend_1m: float = 0.0, real_dex_price_jup: float = 0.0,
                   entry_baseline_spread: float = 0.0) -> bool:
        """Виртуально открыть позицию."""
        fee = DEX_SIZE_USD * DEX_LEVERAGE * self.TAKER_FEE
        self._positions[symbol] = {
            "symbol":       symbol,
            "side":         side,
            "size":         DEX_SIZE_USD,
            "entry_price":  entry_price,
            "entry_spread": spread,
            "sl_price":     sl_price,
            "entry_ts":     time.time(),
            "fee_open":     fee,
            "chain":        chain,
            "pool_address": pool_address,
            "version":      version,
            "liquidity_usd": liquidity_usd,
            "volume_24h":   volume_24h,
            "dex_id":       dex_id,
            "entry_dex_price": entry_dex_price,
            "confirm_count": confirm_count,
            "btc_price":    btc_price,
            "funding_rate": funding_rate,
            "bid_ask_ratio": bid_ask_ratio,
            "trend_1m":     trend_1m,
            "real_dex_price_jup": real_dex_price_jup,
            "mfe":          0.0,
            "mae":          0.0,
            "entry_baseline_spread": entry_baseline_spread,
        }
        self._dump_state()
        logger.info(
            "[PAPER] 📝 ОТКРЫТО %s %s @ %.6f | спред=%.2f%% | sl=%.6f | "
            "виртуальный размер=$%.0f x%d",
            side, symbol, entry_price, spread * 100, sl_price,
            DEX_SIZE_USD, DEX_LEVERAGE,
        )
        return True

    def _dump_state(self):
        """Сохраняем состояние paper trading для дашборда."""
        try:
            with open("testnet_positions_state.json", "w", encoding="utf-8") as f:
                json.dump(self._positions, f, ensure_ascii=False)
            
            pnl_state = {
                "date": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
                "daily_pnl": self._total_pnl,
                "total_pnl": self._total_pnl,
                "win_rate": (self._wins / (self._wins + self._losses) * 100) if (self._wins + self._losses) > 0 else 0,
                "session_peak_equity": self._total_pnl,
                "per_symbol": self._per_symbol_pnl,
            }
            with open("testnet_pnl_state.json", "w", encoding="utf-8") as f:
                json.dump(pnl_state, f, ensure_ascii=False)
        except Exception as e:
            logger.error("[PAPER] Ошибка сохранения стейта: %s", e)

    async def close(self, symbol: str, exit_price: float,
                    exit_spread: float, reason: str):
        """Виртуально закрыть позицию и посчитать PnL."""
        # First copy the pos, then dump state, then pop it so it's safely removed but we still had it for the current loop if needed.
        # Actually, let's just pop it, but since _dump_state saves the *remaining* positions, pop() first means the position is missing from the state file.
        # This is expected behavior since the position is closed. No race condition for JSON.
        pos = self._positions.pop(symbol, None)
        if not pos:
            return

        side        = pos["side"]
        entry_price = pos["entry_price"]
        entry_ts    = pos["entry_ts"]
        fee_open    = pos["fee_open"]
        duration    = time.time() - entry_ts

        # PnL = (цена_выхода - цена_входа) / цена_входа × размер × плечо
        if side == "LONG":
            price_pnl = (exit_price - entry_price) / entry_price
        else:
            price_pnl = (entry_price - exit_price) / entry_price

        gross_pnl = price_pnl * DEX_SIZE_USD * DEX_LEVERAGE
        fee_close = DEX_SIZE_USD * DEX_LEVERAGE * self.TAKER_FEE
        net_pnl   = gross_pnl - fee_open - fee_close

        self._total_pnl += net_pnl
        if net_pnl > 0:
            self._wins += 1
        else:
            self._losses += 1

        total_trades = self._wins + self._losses
        win_rate     = self._wins / total_trades * 100 if total_trades else 0

        sym_stats = self._per_symbol_pnl.setdefault(symbol, {"pnl": 0.0, "trades": 0})
        sym_stats["pnl"] += net_pnl
        sym_stats["trades"] += 1

        trade = {
            "symbol":       symbol,
            "side":         side,
            "entry_price":  entry_price,
            "exit_price":   exit_price,
            "entry_spread": pos["entry_spread"],
            "exit_spread":  exit_spread,
            "net_pnl":      net_pnl,
            "duration":     duration,
            "reason":       reason,
            "chain":        pos["chain"],
        }
        self._trades.append(trade)
        self._dump_state()
        
        try:
            with open("testnet_journal.csv", "a", encoding="utf-8") as f:
                f.write(f"{datetime.now(timezone.utc).isoformat()},{symbol},{side},{entry_price},{exit_price},{pos['entry_spread']},{exit_spread},{net_pnl},{duration},{reason},{pos.get('chain', '')},{pos.get('version', '')},{pos.get('liquidity_usd', 0)},{pos.get('sl_price', 0)},{gross_pnl},{fee_open},{fee_close},{pos.get('volume_24h', 0)},{pos.get('dex_id', '')},{pos.get('entry_dex_price', 0)},{pos.get('confirm_count', 0)},{pos.get('btc_price', 0)},{pos.get('mfe', 0)},{pos.get('mae', 0)},{pos.get('funding_rate', 0)},{pos.get('bid_ask_ratio', 0)},{pos.get('trend_1m', 0)},{pos.get('real_dex_price_jup', 0)}\n")
        except Exception as e:
            logger.error("[PAPER] Ошибка записи в testnet_journal.csv: %s", e)

        emoji = "✅" if net_pnl > 0 else "❌"
        logger.info(
            "[PAPER] %s ЗАКРЫТО %s %s | причина=%s | "
            "entry=%.6f exit=%.6f | "
            "спред: %.2f%% → %.2f%% | "
            "PnL: $%.3f (gross $%.3f) | "
            "длит=%.0fs | "
            "ИТОГО: $%.3f | WR=%.0f%% (%d/%d)",
            emoji, side, symbol, reason,
            entry_price, exit_price,
            pos["entry_spread"] * 100, exit_spread * 100,
            net_pnl, gross_pnl,
            duration,
            self._total_pnl,
            win_rate, self._wins, total_trades,
        )

    def print_summary(self):
        """Полная сводка по всем виртуальным сделкам."""
        total = self._wins + self._losses
        if total == 0:
            logger.info("[PAPER] Нет завершённых сделок")
            return

        win_rate  = self._wins / total * 100
        avg_pnl   = self._total_pnl / total

        # Группировка по причинам закрытия
        reasons: Dict[str, int] = {}
        by_chain: Dict[str, float] = {}
        for t in self._trades:
            reasons[t["reason"]] = reasons.get(t["reason"], 0) + 1
            by_chain[t["chain"]] = by_chain.get(t["chain"], 0.0) + t["net_pnl"]

        logger.info("[PAPER] ══════════════════════════════════════")
        logger.info("[PAPER]  ИТОГИ PAPER TRADING")
        logger.info("[PAPER] ══════════════════════════════════════")
        logger.info("[PAPER] Сделок:    %d  (✅ %d / ❌ %d)", total, self._wins, self._losses)
        logger.info("[PAPER] Win Rate:  %.1f%%", win_rate)
        logger.info("[PAPER] Total PnL: $%.3f", self._total_pnl)
        logger.info("[PAPER] Avg PnL:   $%.3f за сделку", avg_pnl)
        logger.info("[PAPER] Закрытий:  %s",
                    " | ".join(f"{k}={v}" for k, v in reasons.items()))
        logger.info("[PAPER] По сетям:  %s",
                    " | ".join(f"{k}=${v:.2f}" for k, v in by_chain.items()))

        # Топ-5 лучших и худших
        sorted_trades = sorted(self._trades, key=lambda t: t["net_pnl"], reverse=True)
        logger.info("[PAPER] Лучшие сделки:")
        for t in sorted_trades[:3]:
            logger.info("[PAPER]   %s %s $%.3f (спред %.2f%%→%.2f%% за %.0fs)",
                        t["side"], t["symbol"], t["net_pnl"],
                        t["entry_spread"]*100, t["exit_spread"]*100, t["duration"])
        logger.info("[PAPER] Худшие сделки:")
        for t in sorted_trades[-3:]:
            logger.info("[PAPER]   %s %s $%.3f (спред %.2f%%→%.2f%% за %.0fs)",
                        t["side"], t["symbol"], t["net_pnl"],
                        t["entry_spread"]*100, t["exit_spread"]*100, t["duration"])
        logger.info("[PAPER] ══════════════════════════════════════")


# Глобальный экземпляр paper trader
_paper = PaperTrader()

# ═══════════════════════════════════════════════════════════════
# МОНИТОРИНГ ПОЗИЦИЙ
# ═══════════════════════════════════════════════════════════════

async def _monitor_dex_positions():
    """
    Проверяет открытые DEX/CEX позиции каждый скан.
    В PAPER режиме — виртуальные позиции из _paper.
    В LIVE режиме — реальные позиции через _engine.

    Закрывает по трём условиям:
      1. Спред сошёлся < SPREAD_CLOSE_PCT
      2. Таймаут > DEX_MAX_AGE_SEC
      3. Страховочный SL пробит
    """
    # В paper режиме берём позиции из _paper, иначе из _dex_positions
    active = _paper._positions if PAPER_TRADING else _dex_positions
    if not active:
        return

    for sym, pos_data in list(active.items()):

        # LIVE: проверяем что позиция ещё есть на бирже
        norm_sym = _base._normalize_trade_symbol(sym)
        if not PAPER_TRADING and norm_sym not in _base.positions:
            logger.info("[DEX] %s: позиция закрыта биржей, убираем из трекера", sym)
            _dex_positions.pop(sym, None)
            _save_dex_state()
            continue

        now      = time.time()
        age      = now - pos_data["entry_ts"]
        side     = pos_data["side"]
        sl_price = pos_data["sl_price"]
        hot_pair = _ms.hot_pairs.get(sym)
        fut_price = _ms.futures_prices.get(sym)

        # ── Вычислить PnL до проверок выхода ──────────────────
        entry_price = pos_data["entry_price"]
        if fut_price:
            if side == "LONG":
                price_pnl = (fut_price - entry_price) / entry_price
            else:
                price_pnl = (entry_price - fut_price) / entry_price
            gross_pnl = price_pnl * DEX_SIZE_USD * DEX_LEVERAGE
        else:
            gross_pnl = 0.0

        # ── 2. Таймаут удержания позиции ──────────────────────
        if age > DEX_MAX_AGE_SEC:
            fee_threshold = DEX_SIZE_USD * DEX_LEVERAGE * DEX_MIN_PROFIT_CLOSE
            temp_spread = 0.0
            if hot_pair and hot_pair.pool.dex_price > 0 and fut_price:
                temp_spread = (fut_price - hot_pair.pool.dex_price) / hot_pair.pool.dex_price
            
            if gross_pnl > fee_threshold:
                logger.info("[DEX] ⏰ ТАЙМАУТ ПРОФИТ %s, PnL=$%.4f, закрываем", sym, gross_pnl)
                await _close_dex_position(sym, "timeout_profit", exit_price=fut_price or 0.0, exit_spread=temp_spread)
            else:
                logger.warning("[DEX] ⏰ ТАЙМАУТ УБЫТОК %s, PnL=$%.4f, закрываем", sym, gross_pnl)
                await _close_dex_position(sym, "timeout_loss", exit_price=fut_price or 0.0, exit_spread=temp_spread)
            continue

        # ── 3. Страховочный SL ────────────────────────────────
        if fut_price:
            sl_hit = (
                (side == "LONG"  and fut_price <= sl_price) or
                (side == "SHORT" and fut_price >= sl_price)
            )
            if sl_hit:
                logger.warning(
                    "[DEX] 🛑 SL %s %s: цена %.6f прошла sl=%.6f | PnL=$%.4f",
                    side, sym, fut_price, sl_price, gross_pnl,
                )
                temp_spread = 0.0
                if hot_pair and hot_pair.pool.dex_price > 0 and fut_price:
                    temp_spread = (fut_price - hot_pair.pool.dex_price) / hot_pair.pool.dex_price
                await _close_dex_position(sym, "sl_hit", exit_price=fut_price, exit_spread=temp_spread)
                continue

        # Track MAE / MFE / peak_pnl (не требует DEX-цены, только фьючерсную)
        pos_data["mfe"] = max(pos_data.get("mfe", 0.0), gross_pnl)
        pos_data["mae"] = min(pos_data.get("mae", 0.0), gross_pnl)

        peak_pnl = pos_data.get("peak_pnl", 0.0)
        if gross_pnl > peak_pnl:
            pos_data["peak_pnl"] = gross_pnl
            peak_pnl = gross_pnl

        # ── 4. Trailing Take-Profit ───────────────────────────
        trailing_threshold = DEX_SIZE_USD * DEX_LEVERAGE * DEX_TRAILING_ACTIVATE
        if peak_pnl > trailing_threshold:
            callback_level = peak_pnl * (1 - DEX_TRAILING_CALLBACK)
            if gross_pnl <= callback_level:
                logger.info(
                    "[DEX] 📈 TRAILING TP %s: peak=$%.4f now=$%.4f (callback %.0f%%) за %.0fs",
                    sym, peak_pnl, gross_pnl, DEX_TRAILING_CALLBACK * 100, age
                )
                temp_spread = 0.0
                if hot_pair and hot_pair.pool.dex_price > 0 and fut_price:
                    temp_spread = (fut_price - hot_pair.pool.dex_price) / hot_pair.pool.dex_price
                await _close_dex_position(sym, "trailing_tp", exit_price=fut_price, exit_spread=temp_spread)
                continue

        # Если монета ушла из hot_pairs (перестала быть активной на DEX),
        # мы просто ЖДЕМ таймаута, тейк-профита или стоп-лосса. Никаких закрытий в минус!
        if hot_pair is None:
            continue

        dex_age = now - hot_pair.pool.last_updated
        if dex_age > DEX_SPREAD_STALE:
            continue

        dex_price = hot_pair.pool.dex_price
        if not fut_price or not dex_price or dex_price <= 0:
            continue

        current_spread = (fut_price - dex_price) / dex_price
        entry_baseline = pos_data.get("entry_baseline_spread", 0.0)
        anomaly = current_spread - entry_baseline

        logger.info(
            "[DEX MONITOR] %s | fut=%.6f dex=%.6f spread=%.2f%% | anomaly=%.2f%% | PnL=$%.4f | age=%.0fs",
            sym, fut_price, dex_price, current_spread*100, anomaly*100, gross_pnl, age
        )

        # ── 5. Спред сошёлся ──────────────────────────────────
        fee_threshold = DEX_SIZE_USD * DEX_LEVERAGE * DEX_MIN_PROFIT_CLOSE
        if REVERSE_STRATEGY:
            entry_sp = pos_data["entry_spread"]
            entry_abs = abs(entry_sp)
            current_abs = abs(current_spread)
            dynamic_tp_pct = max(0.005, entry_abs * 0.5)
            tp_hit = current_abs >= entry_abs + dynamic_tp_pct
            sl_spread_hit = current_abs <= entry_abs * 0.3

            if tp_hit:
                logger.info(
                    "[DEX] 🎯 ТЕЙК ПРОФИТ (РЕВЕРС) %s: |спред| entry=%.3f%% → now=%.3f%% за %.0fs",
                    sym, entry_abs * 100, current_abs * 100, age
                )
                await _close_dex_position(sym, "tp_hit", exit_price=fut_price, exit_spread=current_spread)
                continue

            if sl_spread_hit:
                logger.warning(
                    "[DEX] 🛑 СТОП ЛОСС РЕВЕРС %s: |спред| entry=%.3f%% → now=%.3f%% за %.0fs",
                    sym, entry_abs * 100, current_abs * 100, age
                )
                await _close_dex_position(sym, "spread_closed", exit_price=fut_price, exit_spread=current_spread)
                continue
        else:
            # Аномалия сошлась + позиция в профите выше комиссии → закрываем
            if abs(anomaly) < SPREAD_CLOSE_PCT + 0.0005 and gross_pnl > fee_threshold:
                logger.info(
                    "[DEX] ✅ АНОМАЛИЯ СОШЛАСЬ %s: аном=%.3f%% PnL=$%.4f (>fee $%.4f) за %.0fs",
                    sym, anomaly * 100, gross_pnl, fee_threshold, age,
                )
                await _close_dex_position(sym, "spread_closed",
                                           exit_price=fut_price,
                                           exit_spread=current_spread)
                continue

            # Аномалия сошлась, но мы в минусе (или ниже fee_threshold).
            # По просьбе пользователя НЕ закрываем, ждем таймаута или тейк-профита.
            pass


async def _close_dex_position(symbol: str, reason: str,
                               exit_price: float = 0.0,
                               exit_spread: float = 0.0):
    """Закрыть позицию — paper или live."""
    if PAPER_TRADING:
        await _paper.close(symbol, exit_price, exit_spread, reason)
    else:
        try:
            norm_sym = _base._normalize_trade_symbol(symbol)
            pos = _base.positions.get(norm_sym)
            if pos:
                amount = pos.get("amount", 0)
                if amount > 0:
                    close_side = "sell" if pos["side"] == "LONG" else "buy"
                    order = await _base.create_order_fast(
                        symbol=symbol, order_type="market",
                        side=close_side, amount=amount, params={}
                    )
                    if order and "id" in order:
                        logger.info("[DEX] ✅ РЕАЛЬНО ЗАКРЫТО НА БИРЖЕ %s (причина=%s), order_id=%s", symbol, reason, order["id"])
                    else:
                        logger.error("[DEX] ❌ ОШИБКА РЕАЛЬНОГО ЗАКРЫТИЯ %s: order=%s", symbol, order)
                    
                    try:
                        await _base.cancel_symbol_orders(symbol)
                    except Exception as e:
                        logger.debug("[DEX] Ошибка отмены ордеров для %s: %s", symbol, e)
                else:
                    logger.warning("[DEX] Нулевой amount при закрытии %s", symbol)
            else:
                logger.warning("[DEX] Попытка закрыть %s, но его нет в _base.positions! (norm_sym=%s)", symbol, norm_sym)

            logger.info("[DEX] Закрыто в трекере %s причина=%s", symbol, reason)
        except Exception as e:
            logger.error("[DEX] ❌ Ошибка при закрытии %s: %s", symbol, e)
            return False

    # В любом случае удаляем из словаря и ставим кулдаун 5 минут
    _cooldowns[symbol] = time.time() + 300.0
    _dex_positions.pop(symbol, None)
    norm_sym = _base._normalize_trade_symbol(symbol)
    _base.positions.pop(norm_sym, None)
    _save_dex_state()

async def _get_jupiter_real_price(pool_address: str, side: str, size_usd: float, token_decimals: int, dex_price: float, session: Any) -> Optional[float]:
    """
    Simulate a swap on Jupiter to get the real execution price for size_usd.
    side = 'LONG' -> We buy Token with USDC.
    side = 'SHORT' -> We sell Token for USDC.
    """
    USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
    
    if side == "LONG":
        input_mint = USDC_MINT
        output_mint = pool_address
        swap_mode = "ExactIn"
        amount = int(size_usd * 1_000_000)
    else:
        input_mint = pool_address
        output_mint = USDC_MINT
        swap_mode = "ExactIn"
        # Calculate token amount based on dex_price
        token_amount = (size_usd / dex_price) if dex_price > 0 else 0
        amount = int(token_amount * (10 ** token_decimals))
        if amount == 0:
            return None
        
    url = f"https://api.jup.ag/swap/v1/quote?inputMint={input_mint}&outputMint={output_mint}&amount={amount}&swapMode={swap_mode}&slippageBps=50"
    
    import aiohttp
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=3)) as resp:
            data = await resp.json()
            if "error" in data:
                logger.warning("[JUPITER] Quote error: %s", data["error"])
                return None
            
            if side == "LONG":
                # We bought token. outAmount is token amount.
                token_amount_raw = float(data.get("outAmount", "0"))
                if token_amount_raw == 0: return None
                token_amount_val = token_amount_raw / (10 ** token_decimals)
                real_price = size_usd / token_amount_val
            else:
                # We sold token for USDC. outAmount is USDC amount.
                usdc_amount_raw = float(data.get("outAmount", "0"))
                if usdc_amount_raw == 0: return None
                usdc_amount = usdc_amount_raw / 1_000_000
                token_amount_val = amount / (10 ** token_decimals)
                real_price = usdc_amount / token_amount_val
                
            return real_price
    except Exception as e:
        logger.error("[JUPITER] Failed to fetch quote: %s", e)
        return None

# ═══════════════════════════════════════════════════════════════
# СТРАТЕГИЯ — заменяет scan_signals_amr
# ═══════════════════════════════════════════════════════════════

class DexSpreadStrategy:
    """
    Стратегия DEX/CEX спреда.
    Устанавливается через _engine.install_strategy_scan()
    по образцу AmrStrategy из v9_amr.
    """
    name = "DEX_SPREAD"

    async def scan_signals(self, target_symbol: Optional[str] = None) -> None:
        """
        Основной сканер. Вызывается _engine каждый тик.
        1. Мониторит открытые позиции
        2. Ищет новые сигналы в горячем списке market_scanner
        """
        now = time.time()
        if getattr(self, "_last_scan_print", 0) < now - 60:
            logger.info("[DEX] Скан спредов: проверка открытых позиций и %d горячих пар...", len(_ms.hot_pairs))
            self._last_scan_print = now

        await _monitor_dex_positions()

        if not _ms.hot_pairs:
            return

        now = time.time()

        # Если передан конкретный символ — проверяем только его
        symbols_to_check = (
            [target_symbol] if target_symbol and target_symbol in _ms.hot_pairs
            else list(_ms.hot_pairs.keys())
        )

        for sym in symbols_to_check:
            hot_pair = _ms.hot_pairs.get(sym)
            if not hot_pair:
                continue

            # Уже в позиции?
            if PAPER_TRADING:
                if _paper.has_position(sym):
                    continue
            else:
                norm_sym = _base._normalize_trade_symbol(sym)
                if sym in _dex_positions or (norm_sym in _base.positions if not PAPER_TRADING else _engine.has_position(sym)):
                    continue

            # Кулдаун?
            if sym in _cooldowns and now < _cooldowns[sym]:
                continue

            # Лимит позиций
            active_count = len(_paper._positions) if PAPER_TRADING else len(_dex_positions)
            if active_count >= DEX_MAX_POSITIONS:
                break

            # Исключённые символы
            if sym in _ms.EXCLUDE_SYMBOLS:
                continue

            # Свежесть DEX цены
            dex_age = now - hot_pair.pool.last_updated
            if dex_age > DEX_SPREAD_STALE:
                continue

            # Минимальная ликвидность
            # EVM chains: строгий фильтр DEX_MIN_LIQ_USD ($400K)
            # Solana: мягкий фильтр $100K (если liq=0 — данных нет, пропускаем фильтр)
            if hot_pair.pool.chain != "solana":
                if hot_pair.pool.liquidity_usd < DEX_MIN_LIQ_USD:
                    continue
            elif hot_pair.pool.liquidity_usd > 0 and hot_pair.pool.liquidity_usd < 100_000:
                logger.debug("[DEX] %s Solana низкая ликвидность $%.0f, пропускаем", sym, hot_pair.pool.liquidity_usd)
                continue

            fut_price = _ms.futures_prices.get(sym)
            dex_price = hot_pair.pool.dex_price

            if not fut_price or not dex_price or dex_price <= 0:
                continue

            spread = (fut_price - dex_price) / dex_price
            anomaly = spread - hot_pair.baseline_spread

            # Фильтр: слишком большой спред = структурный (Jupiter LP, не арбитражный)
            max_spread = 0.05 if hot_pair.pool.chain == "solana" else 0.15
            if abs(anomaly) < SPREAD_ENTRY_PCT or abs(spread) > max_spread:
                continue

            # Фильтр: мёртвый/застывший спред (не движется 3+ скана)
            hist = _spread_history.setdefault(sym, [])
            hist.append(round(anomaly, 4))
            if len(hist) > 5:
                hist.pop(0)
            if len(hist) >= 3:
                sp_max = max(hist[-3:])
                sp_min = min(hist[-3:])
                if (sp_max - sp_min) < 0.0002:  # аномалия не двигалась более 0.02% за 3 скана
                    logger.info("[DEX] %s застывшая аномалия %.2f%% (не движется), пропускаем", sym, anomaly * 100)
                    continue

            # anomaly > 0 → futures дороже базового → SHORT (ждём что futures упадёт)
            # anomaly < 0 → DEX дороже базового → LONG  (ждём что futures вырастет)
            side = "SHORT" if anomaly > 0 else "LONG"
            if REVERSE_STRATEGY:
                side = "LONG" if side == "SHORT" else "SHORT"

            # Тренд расчитываем только для логов (фильтр теперь на стороне DEX-оракула)
            trend_1m = 0.0
            if sym in _ms.price_history and len(_ms.price_history[sym]) >= 2:
                cutoff = time.time() - 60
                old_p = None
                for ts, p in _ms.price_history[sym]:
                    if ts > cutoff:
                        old_p = p
                        break
                new_p = _ms.price_history[sym][-1][1]
                if old_p and old_p > 0:
                    trend_1m = (new_p - old_p) / old_p

            sl_price = (
                round(fut_price * (1 + DEX_SL_PCT), 8) if side == "SHORT"
                else round(fut_price * (1 - DEX_SL_PCT), 8)
            )

            logger.info(
                "[DEX] 🔥 СИГНАЛ %s %s | аномалия=%.2f%% (спред=%.2f%% база=%.2f%%) | тренд=%.2f%% | F=%.6f D=%.6f | "
                "%s/%s | liq=$%.0fK | sl=%.6f",
                side, sym, anomaly * 100, spread * 100, hot_pair.baseline_spread * 100,
                trend_1m * 100, fut_price, dex_price,
                hot_pair.pool.chain, hot_pair.pool.version,
                hot_pair.pool.liquidity_usd / 1000, sl_price,
            )

            # ── Advanced Metrics ──────────────────────────────────────
            funding_rate = _ms.funding_rates.get(sym, 0.0)
                    
            bid_ask_ratio = 0.0
            try:
                ccxt_sym = sym.replace("USDT", "/USDT:USDT")
                ob = await _base.exchange.fetch_order_book(ccxt_sym, limit=20)
                bids_vol = sum(b[1] for b in ob.get("bids", []))
                asks_vol = sum(a[1] for a in ob.get("asks", []))
                if asks_vol > 0:
                    bid_ask_ratio = bids_vol / asks_vol
            except Exception as e:
                logger.warning("OrderBook fetch error %s: %s", ccxt_sym, e)
                
            real_dex_price_jup = 0.0
            if hot_pair.pool.chain == "solana" and hot_pair.pool.pool_address and _ms_session:
                p = await _get_jupiter_real_price(
                    hot_pair.pool.pool_address, side, DEX_SIZE_USD,
                    hot_pair.pool.token_decimals, dex_price, _ms_session
                )
                if p: real_dex_price_jup = p

            # ── Открываем позицию ──────────────────────────────
            _base.TRADE_USD_BASE = DEX_SIZE_USD
            _base.LEVERAGE       = DEX_LEVERAGE
            _base.BTC_TRADE_USD  = DEX_SIZE_USD
            _base.BTC_LEVERAGE   = DEX_LEVERAGE

            if PAPER_TRADING:
                # ── PAPER: виртуальный ордер ───────────────────
                await _paper.open(
                    symbol=sym, side=side,
                    entry_price=fut_price, spread=spread,
                    sl_price=sl_price,
                    chain=hot_pair.pool.chain,
                    version=hot_pair.pool.version,
                    liquidity_usd=hot_pair.pool.liquidity_usd,
                    volume_24h=hot_pair.pool.volume_24h,
                    dex_id=hot_pair.pool.dex_id,
                    entry_dex_price=dex_price,
                    confirm_count=hot_pair.confirm_count,
                    btc_price=_ms.futures_prices.get("BTCUSDT", 0.0),
                    funding_rate=funding_rate,
                    bid_ask_ratio=bid_ask_ratio,
                    trend_1m=trend_1m,
                    real_dex_price_jup=real_dex_price_jup,
                    entry_baseline_spread=hot_pair.baseline_spread,
                )
            else:
                # ── LIVE: реальный ордер через engine ──────────
                try:
                    amount = _base._amount_for_leverage(sym, DEX_SIZE_USD, DEX_LEVERAGE, fut_price)
                    if amount <= 0:
                        logger.warning("[DEX] Некорректный размер amount для %s", sym)
                        continue
                        
                    await _base._set_leverage_with_fallback(sym, DEX_LEVERAGE)
                    
                    order_side = "buy" if side == "LONG" else "sell"
                    sl_price = fut_price * (1 - DEX_SL_PCT) if side == "LONG" else fut_price * (1 + DEX_SL_PCT)
                    
                    order = await _base.create_order_fast(
                        symbol=sym, order_type="market",
                        side=order_side, amount=amount,
                        params={"stopLoss": {"triggerPrice": sl_price}}
                    )
                    
                    if not order or "id" not in order:
                        logger.warning("[DEX] open_trade отклонён %s (create_order_fast fail)", sym)
                        continue
                        
                    # Добавляем в базовые позиции, чтобы _engine.close_trade работал
                    norm_sym = _base._normalize_trade_symbol(sym)
                    _base.positions[norm_sym] = {
                        "side": side,
                        "entry_price": float(order.get("price") or fut_price),
                        "amount": amount,
                        "leverage": DEX_LEVERAGE,
                        "open_time": time.time(),
                        "strategy": "DEX_SPREAD",
                        "size_usd": DEX_SIZE_USD * DEX_LEVERAGE,
                        "_status": "OPEN",
                    }
                    _dex_positions[sym] = {
                        "side":         side,
                        "entry_price":  fut_price,
                        "entry_dex":    dex_price,
                        "entry_spread": spread,
                        "entry_baseline_spread": hot_pair.baseline_spread,
                        "sl_price":     sl_price,
                        "entry_ts":     now,
                        "chain":        hot_pair.pool.chain,
                        "pool_address": hot_pair.pool.pool_address,
                    }
                    _save_dex_state()

                    logger.info(
                        "[DEX] ✅ ОТКРЫТО %s %s @ %.6f | ждём спред < %.2f%%",
                        side, sym, fut_price, SPREAD_CLOSE_PCT * 100,
                    )

                except Exception as e:
                    logger.error("[DEX] Ошибка открытия %s: %s", sym, e)


# ═══════════════════════════════════════════════════════════════
# УСТАНОВКА СТРАТЕГИИ — точно как в v9_amr
# ═══════════════════════════════════════════════════════════════

_dex_strategy = DexSpreadStrategy()
_base.STRATEGY = _dex_strategy
_base.scan_signals = _dex_strategy.scan_signals

# Фильтр для скрытия логов базового бота (AMR / v8.3)
class BaseBotLogFilter(logging.Filter):
    def filter(self, record):
        msg = record.getMessage()
        
        # Скрываем перечисление пар (напр. "16. ARB/USDT:USDT")
        if "/USDT:USDT" in msg and (msg.strip()[0].isdigit() and ". " in msg):
            return False
            
        noise = [
            "Bot v8", "LOOP iter", "HEALTH", "AMR primary",
            "Loaded 0 positions", "ML loaded", "Journal loaded", "Journal:",
            "FIX-54", "LIVE mode", "Binance WS", "Объёмы Binance",
            "Markets loaded", "Binance position mode", "WS Order API",
            "Reconcile", "Warmup done", "connecting →", "connected",
            "Fetching initial candles", "uniq=1000", "Скан рынка (",
            "================================================================="
        ]
        if any(x in msg for x in noise):
            return False
            
        return True

logging.getLogger().addFilter(BaseBotLogFilter())
for name in logging.root.manager.loggerDict:
    logging.getLogger(name).addFilter(BaseBotLogFilter())
_base.BOT_LABEL = "DEX/CEX Spread Bot"

def _install_strategy():
    if not callable(getattr(_dex_strategy, "scan_signals", None)):
        raise RuntimeError("DexSpreadStrategy missing scan_signals()")
    _engine.install_strategy_scan(_dex_strategy.scan_signals)
    logger.info("[DEX] Стратегия DEX_SPREAD установлена")

_install_strategy()


# ═══════════════════════════════════════════════════════════════
# WEBSOCKET CALLBACKS
# ═══════════════════════════════════════════════════════════════

async def _on_candle_close(symbol: str, tf: str, candle):
    """DEX стратегия не использует свечи — пустой callback."""
    pass


async def _on_stop_hunt(symbol: str, direction: str, vol: float, avg: float):
    """Stop-hunt → принудительно закрыть DEX позицию."""
    if symbol not in _dex_positions:
        return
    logger.warning("[DEX] STOP HUNT %s dir=%s → закрываем", symbol, direction)
    await _close_dex_position(symbol, f"stop_hunt_{direction}")


async def _on_order_update(event: dict):
    """Синхронизация ордеров из User Data Stream."""
    order  = event.get("o", {})
    sym    = order.get("s", "")
    status = order.get("X", "")
    side   = order.get("S", "")
    if status == "FILLED" and sym:
        logger.info("[DEX WS] Ордер исполнен: %s %s", sym, side)


# ═══════════════════════════════════════════════════════════════
# ИНИЦИАЛИЗАЦИЯ
# ═══════════════════════════════════════════════════════════════

def _init_ws_engine():
    global _ws_engine
    if not _HAS_WS_ENGINE:
        return
    try:
        _ws_engine = WebSocketEngine(
            symbols         = _engine.symbols,
            api_key         = os.getenv("BINANCE_API_KEY", ""),
            api_secret      = os.getenv("BINANCE_API_SECRET", ""),
            on_candle_close = _on_candle_close,
            on_stop_hunt    = _on_stop_hunt,
            on_order_update = _on_order_update,
        )
        logger.info("[DEX] WebSocketEngine инициализирован (%d символов)",
                    len(_engine.symbols))
    except Exception as e:
        logger.warning("[DEX] WebSocketEngine init failed: %s", e)


# ═══════════════════════════════════════════════════════════════
# ГИБРИДНЫЙ ПОЛЛИНГ DEXSCREENER
# ═══════════════════════════════════════════════════════════════

async def _dexscreener_evm_loop(session: Any):
    """
    Fast-polling loop for EVM chains using DexScreener API.
    Queries the /pairs endpoint for currently open positions on EVM chains.
    Runs every 1 second to eliminate blind spots for open positions.
    """
    logger.info("DexScreener EVM loop запущен (сверхбыстрый поллинг открытых сделок)")
    while not _shutdown_requested:
        try:
            active_pos = _paper._positions if PAPER_TRADING else _dex_positions
            
            evm_symbols = []
            queries = {}
            for sym, pos in list(active_pos.items()):
                chain = pos.get("chain", "").lower()
                pool_addr = pos.get("pool_address", "")
                if chain and chain != "solana" and pool_addr:
                    evm_symbols.append((sym, chain, pool_addr))
                    queries.setdefault(chain, []).append(pool_addr)
            
            if not evm_symbols:
                await asyncio.sleep(1.0)
                continue
                
            for chain, addrs in queries.items():
                addrs_str = ",".join(addrs)
                url = f"https://api.dexscreener.com/latest/dex/pairs/{chain}/{addrs_str}"
                
                try:
                    async with session.get(url, timeout=5) as resp:
                        if resp.status == 200:
                            data = await resp.json()
                            pairs = data.get("pairs", [])
                            for p in pairs:
                                p_addr = p.get("pairAddress", "").lower()
                                price_usd = float(p.get("priceUsd", 0))
                                if price_usd > 0:
                                    for sym, c, addr in evm_symbols:
                                        if addr.lower() == p_addr:
                                            hp = _ms.hot_pairs.get(sym)
                                            if hp:
                                                hp.pool.dex_price = price_usd
                                                hp.pool.last_updated = time.time()
                except Exception as e:
                    logger.debug("[DexScreener] Ошибка запроса %s: %s", chain, e)
            
            await asyncio.sleep(1.0)
            
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error("Ошибка в _dexscreener_evm_loop: %s", e)
            await asyncio.sleep(1.0)


# ═══════════════════════════════════════════════════════════════
# ГЛАВНАЯ ФУНКЦИЯ ЗАПУСКА
# ═══════════════════════════════════════════════════════════════

async def _sync_dex_positions():
    """
    Периодически опрашивает Binance на наличие позиций.
    Если находит позицию, которой нет в _dex_positions, и ее объем > $2.0, закрывает по рынку.
    """
    logger.info("[DEX] 🔄 Синхронизатор позиций запущен (опрос каждые 60с)")
    while not _shutdown_requested:
        await asyncio.sleep(60)
        
        # Сборка мусора для кулдаунов (чтобы не текло память)
        now_ts = time.time()
        for k in list(_cooldowns.keys()):
            if now_ts > _cooldowns[k]:
                del _cooldowns[k]

        if getattr(_base, "exchange", None) is None:
            continue
            
        try:
            # Опрашиваем реальные фьючерсные позиции
            raw = await asyncio.wait_for(_base.exchange.fetch_positions(), timeout=15.0)
            
            for p in raw:
                # CCXT fetch_positions возвращает contracts как float
                contracts = float(p.get("contracts", 0) or 0)
                if contracts <= 0:
                    continue
                    
                sym = p.get("symbol", "")
                if not sym.endswith("USDT") and not ":USDT" in sym:
                    continue
                    
                # Жесткая нормализация CCXT символа (например 'WET/USDT:USDT' -> 'WETUSDT')
                # Внутренний _base._normalize_trade_symbol мог оставлять '/USDT:USDT' в зависимости от движка
                norm_sym = sym.split(":")[0].replace("/", "")
                
                # Если позиция уже под нашим контролем — всё ок
                if norm_sym in _dex_positions:
                    continue
                    
                # Считаем объем позиции в долларах (зависит от цены)
                mark_price = float(p.get("markPrice", 0) or 0)
                notional = contracts * mark_price
                
                # Игнорируем пыль (остатки от округления, а также позиции < Min Notional $5)
                if notional < 5.5:
                    continue
                    
                # Нашли осиротевшую полноценную позицию! Закрываем!
                logger.warning("[DEX] 🚨 НАЙДЕНА ОСИРОТЕВШАЯ ПОЗИЦИЯ %s (size=$%.2f)! Принудительно закрываем...", norm_sym, notional)
                
                side = p.get("side", "").lower() # 'long' или 'short'
                close_side = "sell" if side == "long" else "buy"
                
                try:
                    await _base.create_order_fast(
                        symbol=norm_sym,
                        order_type="market",
                        side=close_side,
                        amount=contracts,
                        params={"reduceOnly": True}
                    )
                    logger.info("[DEX] ✅ Осиротевшая позиция %s успешно закрыта.", norm_sym)
                    
                    try:
                        await _base.cancel_symbol_orders(norm_sym)
                    except Exception as e:
                        logger.debug("[DEX] Ошибка отмены ордеров осиротевшей %s: %s", norm_sym, e)
                        
                except Exception as ex:
                    logger.error("[DEX] ❌ Ошибка закрытия осиротевшей позиции %s: %s", norm_sym, ex)
                    
        except asyncio.TimeoutError:
            logger.warning("[DEX] 🔄 Синхронизатор: таймаут fetch_positions")
        except Exception as e:
            logger.error("[DEX] 🔄 Синхронизатор: ошибка fetch_positions: %s", e)

async def dex_main():
    global _shutdown_requested

    _init_ws_engine()

    global _ms_session
    import aiohttp
    connector  = aiohttp.TCPConnector(limit=30, ssl=True)
    ms_session = aiohttp.ClientSession(connector=connector)
    _ms_session = ms_session

    scanner = _ms.MarketScanner()
    scanner.session = ms_session

    # Dummy структура чтобы market_scanner не писал "торговля выкл"
    class DummyPM:
        def status_str(self):
            active = len(_paper._positions) if PAPER_TRADING else len(_dex_positions)
            return f"{active}/{DEX_MAX_POSITIONS} поз."
    class DummyScanner:
        def __init__(self):
            self.pm = DummyPM()
    scanner.fast_scanner = DummyScanner()

    logger.info(
        "[DEX] Запуск DEX/CEX Spread бота | "
        "entry=%.1f%% close=%.1f%% sl=%.1f%% | "
        "max_pos=%d leverage=%dx size=$%.0f",
        SPREAD_ENTRY_PCT * 100, SPREAD_CLOSE_PCT * 100, DEX_SL_PCT * 100,
        DEX_MAX_POSITIONS, DEX_LEVERAGE, DEX_SIZE_USD,
    )
    logger.info("[DEX] Сети: %s + Solana", ", ".join(_ms.SCAN_CHAINS_EVM))

    if not PAPER_TRADING and os.path.exists("live_dex_positions.json"):
        try:
            with open("live_dex_positions.json", "r", encoding="utf-8") as f:
                _dex_positions.update(json.load(f))
            logger.info("[DEX] Загружено %d позиций из live_dex_positions.json", len(_dex_positions))
            
            # Populate _base.positions to prevent _monitor_dex_positions from thinking they were closed
            for sym, pos_data in _dex_positions.items():
                norm_sym = _base._normalize_trade_symbol(sym)
                _base.positions[norm_sym] = {
                    "side": pos_data.get("side", "LONG"),
                    "entry_price": pos_data.get("entry_price", 0.0),
                    "amount": pos_data.get("amount", 0.0),
                    "leverage": DEX_LEVERAGE,
                    "open_time": pos_data.get("open_time", time.time()),
                    "strategy": "DEX_SPREAD",
                    "size_usd": DEX_SIZE_USD * DEX_LEVERAGE,
                    "_status": "OPEN",
                }
        except Exception as e:
            logger.error("[DEX] Ошибка загрузки live_dex_positions.json: %s", e)

    async def _dummy_bracket_health_task():
        while not _shutdown_requested:
            await asyncio.sleep(86400)
    _base.bracket_health_task = _dummy_bracket_health_task

    tasks = []

    # ── Market Scanner ──────────────────────────────────────────
    tasks += [
        asyncio.create_task(_ms.binance_ws_loop(),              name="ms_binance_ws"),
        asyncio.create_task(scanner.volume_refresh_loop(),      name="ms_vol_refresh"),
        asyncio.create_task(scanner.funding_refresh_loop(),     name="ms_fund_refresh"),
        asyncio.create_task(scanner.market_scan_loop(),         name="ms_market_scan"),
        asyncio.create_task(_ms.hot_pairs_loop(ms_session),     name="ms_hot_pairs"),
        asyncio.create_task(_ms.solana_jupiter_loop(ms_session),name="ms_jupiter"),
        asyncio.create_task(scanner.stats_loop(),               name="ms_stats"),
        asyncio.create_task(_dexscreener_evm_loop(ms_session),  name="ms_dexscreener_evm"),
        asyncio.create_task(_sync_dex_positions(),              name="ms_sync_positions"),
    ]

    # ── WebSocketEngine (опционально) ───────────────────────────
    if _ws_engine is not None:
        logger.info("[DEX] Режим: WebSocket real-time + engine REST polling")
        tasks.append(asyncio.create_task(_ws_engine.start(), name="ws_engine"))
    else:
        logger.info("[DEX] Режим: только engine REST polling (WS не найден)")

    # ── Основной движок (как _engine.run_main() в v9_amr) ──────
    async def _run_engine():
        retries = 0
        while not _shutdown_requested:
            try:
                await _engine.run_main()
                logger.warning("[DEX] engine.run_main() завершился")
                break
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                retries += 1
                logger.critical("[DEX] engine crash #%d: %s", retries, exc, exc_info=True)
                if retries >= 3 or _shutdown_requested:
                    break
                wait = min(30, 5 * retries)
                logger.warning("[DEX] Перезапуск engine через %ds...", wait)
                await asyncio.sleep(wait)

    tasks.append(asyncio.create_task(_run_engine(), name="engine_main"))

    # ── Graceful shutdown ───────────────────────────────────────
    async def _shutdown_monitor():
        while not _shutdown_requested:
            await asyncio.sleep(0.5)
        logger.warning("[DEX] Shutdown, отменяем задачи...")
        for t in tasks:
            if not t.done():
                t.cancel()

    tasks.append(asyncio.create_task(_shutdown_monitor(), name="shutdown_monitor"))

    try:
        await asyncio.gather(*tasks, return_exceptions=True)
    except asyncio.CancelledError:
        logger.info("[DEX] Задачи отменены")
    finally:
        if PAPER_TRADING:
            _paper.print_summary()
        elif _dex_positions:
            logger.warning("[DEX] Закрываем %d позиций при остановке...",
                           len(_dex_positions))
            for sym in list(_dex_positions.keys()):
                await _close_dex_position(sym, "shutdown")
        await ms_session.close()
        logger.info("[DEX] Бот остановлен")


# ═══════════════════════════════════════════════════════════════
# ТОЧКА ВХОДА
# ═══════════════════════════════════════════════════════════════

if __name__ == "__main__":

    # Single-instance lock (как в v9_amr)
    _PID_FILE = os.path.join(
        os.path.dirname(os.path.abspath(__file__)), ".dex_bot.lock"
    )
    _lock_fh = open(_PID_FILE, "w")
    try:
        fcntl.flock(_lock_fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print("[DEX Bot] Другой экземпляр уже запущен.")
        raise SystemExit(1)
    _lock_fh.write(str(os.getpid()))
    _lock_fh.flush()
    atexit.register(
        lambda: (fcntl.flock(_lock_fh, fcntl.LOCK_UN), _lock_fh.close())
    )

    # WebSocket обязателен только если найден
    if not _HAS_WS_ENGINE:
        print("[DEX Bot] ⚠️  websocket_engine.py не найден — запуск без WS")

    # Signal handlers
    def _handle_signal(signum, frame):
        global _shutdown_requested
        logger.warning("[DEX Bot] Сигнал %d, graceful shutdown...", signum)
        _shutdown_requested = True

    _signal_module.signal(_signal_module.SIGTERM, _handle_signal)
    _signal_module.signal(_signal_module.SIGINT,  _handle_signal)

    print(f"[DEX Bot] ══════════════════════════════════════════")
    print(f"[DEX Bot]  DEX/CEX Spread стратегия")
    if PAPER_TRADING:
        print(f"[DEX Bot]  🟡 PAPER TRADING РЕЖИМ (реальные ордера НЕ отправляются)")
    else:
        print(f"[DEX Bot]  🔴 LIVE TRADING РЕЖИМ")
    print(f"[DEX Bot] ══════════════════════════════════════════")
    print(f"[DEX Bot] Вход:      спред > {SPREAD_ENTRY_PCT*100:.1f}%")
    print(f"[DEX Bot] Выход:     спред < {SPREAD_CLOSE_PCT*100:.1f}%")
    print(f"[DEX Bot] SL:        {DEX_SL_PCT*100:.1f}% (страховочный)")
    print(f"[DEX Bot] Таймаут:   {DEX_MAX_AGE_SEC//60} мин")
    print(f"[DEX Bot] Плечо:     {DEX_LEVERAGE}x")
    print(f"[DEX Bot] Размер:    ${DEX_SIZE_USD}")
    print(f"[DEX Bot] Макс. поз: {DEX_MAX_POSITIONS}")
    print(f"[DEX Bot] Сети:      {', '.join(_ms.SCAN_CHAINS_EVM)} + Solana")
    print(f"[DEX Bot] WebSocket: {'✓' if _HAS_WS_ENGINE else '✗ (не найден)'}")
    print(f"[DEX Bot] ══════════════════════════════════════════")

    try:
        asyncio.run(dex_main())
    except KeyboardInterrupt:
        logger.info("[DEX Bot] Остановлен пользователем")
    except asyncio.CancelledError:
        logger.info("[DEX Bot] Shutdown завершён")
