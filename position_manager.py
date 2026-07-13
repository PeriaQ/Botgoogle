"""
position_manager.py
====================
Модуль управления позициями для fast_dex_scanner.py

Ключевые возможности:
  - Динамическое закрытие по спреду (Вариант Б)
  - Защита от рассинхронизации статусов (State Desync Guard)
  - Интеграция с Rust gRPC executor через rust_exec_shadow_client.py
  - Экспоненциальный бэкофф при gRPC ошибках
  - Детальный PnL лог каждой позиции

Принцип State Desync Guard:
  Если SL сработал на Binance, а Python не знает об этом —
  следующий вызов close_position отправит ордер ПОКУПКИ
  вместо закрытия, открыв случайную LONG позицию.
  Защита: перед закрытием проверяем реальный статус позиции
  через Binance REST API. Если позиции нет — не шлём ордер.
"""

import asyncio
import logging
import time
import uuid
import aiohttp
from dataclasses import dataclass, field
from typing import Optional

# ──────────────────────────────────────────────────────────────
# НАСТРОЙКИ
# ──────────────────────────────────────────────────────────────

RUST_EXEC_ADDR     = "127.0.0.1:50051"
RUST_EXEC_TIMEOUT  = 3.0

# Пороги — должны совпадать с fast_dex_scanner.py
SPREAD_ENTRY_PCT   = 0.005    # 0.5% — вход
SPREAD_CLOSE_PCT   = 0.001    # 0.1% — выход по спреду
SL_PCT             = 0.015    # 1.5% — страховочный SL
RISK_PCT           = 0.01     # 1%   — риск на сделку
ACCOUNT_BALANCE    = 500.0    # USD  — обновляй или подключи к Binance API
LEVERAGE           = 5

MAX_OPEN_POSITIONS = 3
MAX_POSITION_AGE   = 600      # 10 минут

# Мониторинг позиций
MONITOR_INTERVAL   = 5        # секунд между проверками

# Binance REST для проверки реальных позиций (State Desync Guard)
BINANCE_API_KEY    = ""       # заполни из .env
BINANCE_API_SECRET = ""       # заполни из .env
BINANCE_POS_URL    = "https://fapi.binance.com/fapi/v2/positionRisk"

# Whitelist: symbol → разрешённое направление ("short"/"long"/"both")
WHITELIST_DIRECTION: dict[str, str] = {
    "AEROUSDT":    "short",
    "VELVETUSDT":  "short",
    "POPCATUSDT":  "short",
    "MELANIAUSDT": "long",
    "PLAYUSDT":    "short",
    "CTRUSDT":     "short",
}

# gRPC ретраи
GRPC_RETRY_MAX     = 2
GRPC_RETRY_DELAY   = 1.0

# ──────────────────────────────────────────────────────────────
# СТРУКТУРЫ ДАННЫХ
# ──────────────────────────────────────────────────────────────

@dataclass
class OpenPosition:
    symbol:           str
    side:             str       # "BUY" (long) или "SELL" (short)
    entry_price:      float
    entry_dex_price:  float
    entry_spread:     float     # signed spread на момент входа
    qty:              float
    sl_price:         float
    chain:            str
    entry_ts:         float = field(default_factory=time.time)
    client_order_id:  str   = field(default_factory=lambda: f"dex_{uuid.uuid4().hex[:12]}")
    exchange_order_id: str  = ""
    last_spread:      float = 0.0
    last_check_ts:    float = field(default_factory=time.time)


@dataclass
class TradeResult:
    symbol:        str
    side:          str
    entry_price:   float
    exit_price:    float
    qty:           float
    spread_entry:  float
    spread_exit:   float
    close_reason:  str    # "spread_closed" | "timeout" | "sl_hit" | "desync_skip"
    pnl_pct:       float
    duration_sec:  float


# ──────────────────────────────────────────────────────────────
# STATE DESYNC GUARD — проверка реального статуса на Binance
# ──────────────────────────────────────────────────────────────

class BinancePositionChecker:
    """
    Проверяет реальные открытые позиции через Binance REST API.
    Используется как защита от рассинхронизации: если SL сработал
    на бирже, а наш Python-трекер этого не знает.
    """

    def __init__(self, session: aiohttp.ClientSession, log: logging.Logger):
        self.session = session
        self.log = log
        self._cache: dict[str, float] = {}   # symbol → positionAmt (кэш на 5 сек)
        self._cache_ts: float = 0

    async def get_real_position(self, symbol: str) -> float:
        """
        Вернуть реальный размер позиции на Binance.
        >0 = LONG, <0 = SHORT, 0 = нет позиции.
        Если API ключ не задан — возвращает None (проверка пропускается).
        """
        if not BINANCE_API_KEY:
            return None   # проверка отключена, API ключ не задан

        now = time.time()
        # Кэш на 5 секунд чтобы не спамить API
        if now - self._cache_ts < 5.0:
            return self._cache.get(symbol, 0.0)

        try:
            import hmac
            import hashlib
            from urllib.parse import urlencode

            ts = int(now * 1000)
            params = {"timestamp": ts, "symbol": symbol}
            query = urlencode(params)
            sig = hmac.new(
                BINANCE_API_SECRET.encode(),
                query.encode(),
                hashlib.sha256,
            ).hexdigest()
            params["signature"] = sig

            async with self.session.get(
                BINANCE_POS_URL,
                params=params,
                headers={"X-MBX-APIKEY": BINANCE_API_KEY},
                timeout=aiohttp.ClientTimeout(total=3),
            ) as r:
                if r.status != 200:
                    self.log.warning("Binance positionRisk HTTP %d", r.status)
                    return None
                data = await r.json()

            self._cache = {p["symbol"]: float(p["positionAmt"]) for p in data}
            self._cache_ts = now
            return self._cache.get(symbol, 0.0)

        except Exception as e:
            self.log.warning("State Desync Guard ошибка: %s", e)
            return None   # при ошибке пропускаем проверку


# ──────────────────────────────────────────────────────────────
# МЕНЕДЖЕР ПОЗИЦИЙ
# ──────────────────────────────────────────────────────────────

class PositionManager:

    def __init__(self, logger: logging.Logger):
        self.log = logger
        self.positions: dict[str, OpenPosition] = {}
        self.trade_history: list[TradeResult] = []
        self._monitor_task: Optional[asyncio.Task] = None
        self._session: Optional[aiohttp.ClientSession] = None
        self._desync_guard: Optional[BinancePositionChecker] = None
        self._grpc_execute = None

        # Загружаем gRPC клиент
        try:
            from rust_exec_shadow_client import rust_exec_shadow_execute
            self._grpc_execute = rust_exec_shadow_execute
            self.log.info("gRPC клиент загружен ✓")
        except ImportError:
            self.log.error(
                "rust_exec_shadow_client.py не найден! "
                "Положи его рядом с position_manager.py"
            )

    # ── Запуск / остановка ────────────────────────────────────

    def start(self):
        """Запустить фоновый монитор (таймаут-проверки)."""
        self._session = aiohttp.ClientSession()
        self._desync_guard = BinancePositionChecker(self._session, self.log)
        self._monitor_task = asyncio.create_task(
            self._timeout_monitor(), name="pos_monitor"
        )
        self.log.info(
            "PositionManager запущен | whitelist: %d пар | max_pos: %d | "
            "desync_guard: %s",
            len(WHITELIST_DIRECTION),
            MAX_OPEN_POSITIONS,
            "ВКЛ" if BINANCE_API_KEY else "ВЫКЛ (нет API ключа)",
        )

    def stop(self):
        if self._monitor_task:
            self._monitor_task.cancel()
        if self._session:
            asyncio.create_task(self._session.close())

    # ── Сигнал о спреде ───────────────────────────────────────

    async def on_spread(self, tick) -> bool:
        """
        Принять SpreadTick из сканера. Открыть позицию если:
          - пара в whitelist
          - нет уже открытой позиции по этой паре
          - не превышен лимит одновременных позиций
          - спред соответствует разрешённому направлению

        Возвращает True если позиция открыта.
        """
        sym    = tick.symbol
        spread = tick.spread_pct

        # 1. Whitelist
        allowed = WHITELIST_DIRECTION.get(sym)
        if not allowed:
            return False

        # 2. Уже есть позиция по этой паре?
        if sym in self.positions:
            return False

        # 3. Лимит позиций
        if len(self.positions) >= MAX_OPEN_POSITIONS:
            self.log.debug("Лимит позиций (%d), пропуск %s", MAX_OPEN_POSITIONS, sym)
            return False

        # 4. Направление
        if allowed == "short" and spread <= 0:
            return False   # пара настроена только на SHORT, а спред обратный
        if allowed == "long"  and spread >= 0:
            return False

        side = "SELL" if spread > 0 else "BUY"

        # 5. Расчёт объёма
        # qty = (balance * risk_pct) / (futures_price * sl_pct)
        # SL_PCT используется как знаменатель — это риск в единицах цены
        qty = (ACCOUNT_BALANCE * RISK_PCT) / (tick.futures_price * SL_PCT)
        qty = round(qty, 3)
        if qty <= 0:
            self.log.warning("qty=0 для %s, пропуск", sym)
            return False

        # 6. Страховочный стоп-лосс
        if side == "SELL":
            sl_price = round(tick.futures_price * (1 + SL_PCT), 8)  # SHORT → SL выше
        else:
            sl_price = round(tick.futures_price * (1 - SL_PCT), 8)  # LONG  → SL ниже

        # 7. Формируем gRPC запрос
        client_order_id = f"dex_{uuid.uuid4().hex[:12]}"
        idempotency_key = f"dex_{sym}_{int(time.time())}"

        req = {
            "idempotency_key":  idempotency_key,
            "symbol":           sym,
            "side":             side,
            "qty":              qty,
            "order_type":       "MARKET",
            "price":            0.0,
            "stop_loss":        sl_price,
            "take_profit":      0.0,    # TP не выставляем — закрываем динамически
            "client_order_id":  client_order_id,
            "meta": {
                "strategy":      "dex_cex_spread",
                "entry_spread":  f"{spread:.5f}",
                "dex_price":     f"{tick.dex_price:.8f}",
                "chain":         tick.chain,
                "latency_ms":    f"{tick.latency_ms:.0f}",
            },
        }

        # 8. Отправить в Rust executor
        self.log.info(
            "СИГНАЛ %s %s | спред=%.2f%% | entry=%.6f | dex=%.6f | qty=%.4f | sl=%.6f | lat=%.0fms",
            side, sym, spread * 100, tick.futures_price, tick.dex_price,
            qty, sl_price, tick.latency_ms,
        )

        result = await self._grpc_send(req)
        if not result or not result.get("accepted"):
            self.log.error("❌ Ордер не принят %s: %s", sym, result)
            return False

        # 9. Сохранить позицию
        pos = OpenPosition(
            symbol=sym,
            side=side,
            entry_price=tick.futures_price,
            entry_dex_price=tick.dex_price,
            entry_spread=spread,
            qty=qty,
            sl_price=sl_price,
            chain=tick.chain,
            client_order_id=client_order_id,
            exchange_order_id=result.get("exchange_order_id", ""),
            last_spread=spread,
        )
        self.positions[sym] = pos

        self.log.info(
            "✅ ОТКРЫТО %s %s | exchange_id=%s | qty=%.4f | sl=%.6f",
            side, sym, pos.exchange_order_id, qty, sl_price,
        )
        return True

    # ── Проверка открытой позиции ─────────────────────────────

    async def check_position(self, sym: str, current_spread: float,
                              futures_price: float, dex_price: float) -> bool:
        """
        Проверить нужно ли закрыть позицию.
        Вызывается из scan_loop при каждом тике для пар с открытой позицией.
        Возвращает True если позиция закрыта.
        """
        pos = self.positions.get(sym)
        if not pos:
            return False

        now = time.time()
        age = now - pos.entry_ts
        pos.last_spread = current_spread
        pos.last_check_ts = now

        # ── Условие 1: спред сошёлся ──────────────────────────
        if abs(current_spread) < SPREAD_CLOSE_PCT:
            self.log.info(
                "✅ СПРЕД СОШЁЛСЯ %s: %.3f%% → %.3f%% за %.0fs",
                sym, pos.entry_spread * 100, current_spread * 100, age,
            )
            await self._close(pos, "spread_closed", futures_price, current_spread)
            return True

        # ── Условие 2: SL пробит (локальная проверка) ─────────
        sl_hit = (
            (pos.side == "SELL" and futures_price >= pos.sl_price) or
            (pos.side == "BUY"  and futures_price <= pos.sl_price)
        )
        if sl_hit:
            self.log.warning(
                "🛑 SL ПРОБИТ %s: цена %.6f прошла sl=%.6f",
                sym, futures_price, pos.sl_price,
            )
            await self._close(pos, "sl_hit", futures_price, current_spread)
            return True

        # ── Условие 3: таймаут ────────────────────────────────
        if age > MAX_POSITION_AGE:
            self.log.warning("⏰ ТАЙМАУТ %s: позиция держится %.0f сек", sym, age)
            await self._close(pos, "timeout", futures_price, current_spread)
            return True

        return False

    # ── Закрытие позиции ──────────────────────────────────────

    async def _close(self, pos: OpenPosition, reason: str,
                     exit_price: float, exit_spread: float):
        """
        Закрыть позицию через gRPC.

        STATE DESYNC GUARD:
          Перед отправкой ордера проверяем реальный размер позиции
          на Binance. Если позиция уже нулевая (SL сработал на бирже)
          — не шлём ордер, иначе откроем случайную противоположную позицию.
        """
        sym = pos.symbol

        # ── State Desync Guard ─────────────────────────────────
        real_pos = await self._desync_guard.get_real_position(sym)

        if real_pos is not None:
            pos_is_zero = abs(real_pos) < 1e-8
            wrong_side  = (pos.side == "SELL" and real_pos > 0) or \
                          (pos.side == "BUY"  and real_pos < 0)

            if pos_is_zero:
                self.log.warning(
                    "⚠️  STATE DESYNC [%s]: наш трекер думает позиция открыта, "
                    "но Binance вернул positionAmt=%.4f. "
                    "SL сработал на бирже? Пропускаем close-ордер.",
                    sym, real_pos,
                )
                # Убираем из трекера без отправки ордера
                self._record_result(pos, reason="desync_skip",
                                    exit_price=exit_price, exit_spread=exit_spread)
                self.positions.pop(sym, None)
                return

            if wrong_side:
                self.log.error(
                    "🚨 STATE DESYNC CRITICAL [%s]: наш side=%s но Binance positionAmt=%.4f "
                    "(противоположная сторона!). СТОП — не шлём ордер.",
                    sym, pos.side, real_pos,
                )
                self.positions.pop(sym, None)
                return

        # ── Формируем close-ордер ─────────────────────────────
        close_side = "BUY" if pos.side == "SELL" else "SELL"
        req = {
            "idempotency_key": f"dex_cl_{pos.client_order_id}_{int(time.time())}",
            "symbol":          sym,
            "side":            close_side,
            "qty":             pos.qty,
            "order_type":      "MARKET",
            "price":           0.0,
            "stop_loss":       0.0,
            "take_profit":     0.0,
            "client_order_id": f"dex_cl_{uuid.uuid4().hex[:12]}",
            "meta": {
                "strategy":       "dex_cex_spread_close",
                "close_reason":   reason,
                "entry_spread":   f"{pos.entry_spread:.5f}",
                "exit_spread":    f"{exit_spread:.5f}",
                "position_age":   f"{time.time() - pos.entry_ts:.0f}s",
                "orig_client_id": pos.client_order_id,
                "entry_sl":       f"{pos.sl_price:.8f}",
            },
        }

        result = await self._grpc_send(req)
        ok = result and result.get("accepted")

        # ── Рассчитать PnL ────────────────────────────────────
        self._record_result(pos, reason=reason,
                            exit_price=exit_price, exit_spread=exit_spread)
        self.positions.pop(sym, None)

        status = "✅" if ok else "⚠️ (gRPC не принял)"
        duration = time.time() - pos.entry_ts
        pnl = self._calc_pnl(pos, exit_price)
        self.log.info(
            "%s ЗАКРЫТО %s %s | причина=%s | PnL≈%.2f%% | "
            "спред: %.2f%% → %.2f%% | длит=%.0fs",
            status, pos.side, sym, reason,
            pnl, pos.entry_spread * 100, exit_spread * 100, duration,
        )

    # ── Таймаут-монитор (фоновая задача) ──────────────────────

    async def _timeout_monitor(self):
        """
        Резервная проверка таймаутов на случай если scan_loop
        не обновлял спред по какой-то паре (DEX не отвечал и т.п.)
        """
        while True:
            await asyncio.sleep(MONITOR_INTERVAL)
            now = time.time()
            stale = [
                (sym, pos) for sym, pos in list(self.positions.items())
                if now - pos.entry_ts > MAX_POSITION_AGE
            ]
            for sym, pos in stale:
                self.log.warning(
                    "⏰ ТАЙМАУТ (монитор) %s: %.0f сек без закрытия",
                    sym, now - pos.entry_ts,
                )
                # Используем last known price
                await self._close(
                    pos, "timeout",
                    exit_price=pos.entry_price,   # нет свежей цены — используем entry
                    exit_spread=pos.last_spread,
                )

    # ── gRPC отправка с ретраями ──────────────────────────────

    async def _grpc_send(self, req: dict) -> Optional[dict]:
        if not self._grpc_execute:
            self.log.error("gRPC клиент недоступен: %s", req.get("symbol"))
            return None

        for attempt in range(GRPC_RETRY_MAX + 1):
            try:
                result = await self._grpc_execute(
                    req,
                    addr=RUST_EXEC_ADDR,
                    timeout_sec=RUST_EXEC_TIMEOUT,
                    logger=self.log,
                )
                return result
            except Exception as e:
                wait = GRPC_RETRY_DELAY * (2 ** attempt)
                self.log.warning(
                    "gRPC ошибка %s попытка %d/%d: %s, ждём %.1fs",
                    req.get("symbol"), attempt + 1, GRPC_RETRY_MAX, e, wait,
                )
                if attempt < GRPC_RETRY_MAX:
                    await asyncio.sleep(wait)

        self.log.error("gRPC: все попытки исчерпаны для %s", req.get("symbol"))
        return None

    # ── Утилиты ───────────────────────────────────────────────

    def _calc_pnl(self, pos: OpenPosition, exit_price: float) -> float:
        """Приблизительный PnL в % с учётом плеча."""
        if pos.entry_price <= 0:
            return 0.0
        if pos.side == "SELL":
            return (pos.entry_price - exit_price) / pos.entry_price * 100 * LEVERAGE
        else:
            return (exit_price - pos.entry_price) / pos.entry_price * 100 * LEVERAGE

    def _record_result(self, pos: OpenPosition, reason: str,
                       exit_price: float, exit_spread: float):
        """Сохранить результат сделки в историю."""
        result = TradeResult(
            symbol=pos.symbol,
            side=pos.side,
            entry_price=pos.entry_price,
            exit_price=exit_price,
            qty=pos.qty,
            spread_entry=pos.entry_spread,
            spread_exit=exit_spread,
            close_reason=reason,
            pnl_pct=self._calc_pnl(pos, exit_price),
            duration_sec=time.time() - pos.entry_ts,
        )
        self.trade_history.append(result)

    def status_str(self) -> str:
        if not self.positions:
            return "нет открытых позиций"
        now = time.time()
        parts = []
        for sym, pos in self.positions.items():
            spread_now = f"{pos.last_spread*100:.2f}%" if pos.last_spread else "?"
            parts.append(
                f"{pos.side} {sym} age={now-pos.entry_ts:.0f}s "
                f"spread={spread_now}"
            )
        return " | ".join(parts)

    def print_summary(self):
        """Вывести сводку по всем сделкам."""
        if not self.trade_history:
            self.log.info("История сделок пуста")
            return
        total   = len(self.trade_history)
        wins    = sum(1 for t in self.trade_history if t.pnl_pct > 0)
        avg_pnl = sum(t.pnl_pct for t in self.trade_history) / total
        reasons = {}
        for t in self.trade_history:
            reasons[t.close_reason] = reasons.get(t.close_reason, 0) + 1
        self.log.info(
            "ИТОГ | сделок: %d | прибыльных: %d (%.0f%%) | avg PnL: %.2f%% | "
            "причины закрытия: %s",
            total, wins, wins / total * 100, avg_pnl,
            ", ".join(f"{k}={v}" for k, v in reasons.items()),
        )
