#!/usr/bin/env python3
"""
websocket_engine.py — Production WebSocket Engine
Binance USDM Futures | Strategy v3.3-final

Потоки:
  ├── Klines        5m + 15m  (свечи, индикаторы, структура)
  ├── Mark Price    @1s       (funding rate все пары)
  ├── Book Ticker   realtime  (bid/ask/spread)
  ├── AggTrade                (Stop Hunt детектор)
  └── User Data Stream        (ордера, позиции, корреляция)

Принципы:
  - Один WS-коннект на группу потоков (combined stream)
  - Авто-реконнект с экспоненциальным backoff
  - REST warmup перед подключением WS
  - Все данные в MarketState (single-threaded asyncio)
  - AggTrade аккумулируется за скользящее окно 30 сек
"""

import asyncio
import json
import logging
import os
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Callable, Optional, Union, Any

import aiohttp

logger = logging.getLogger(__name__)

# ─────────────────────────────────────────────────────────────────────────────
# Constants
# ─────────────────────────────────────────────────────────────────────────────

WSS_PUBLIC_COMBINED = "wss://fstream.binance.com/public/stream?streams="
WSS_MARKET_COMBINED = "wss://fstream.binance.com/market/stream?streams="
WSS_PRIVATE_WS      = "wss://fstream.binance.com/private/ws"
REST_BASE        = "https://fapi.binance.com"
MAX_CANDLES      = 1000         # глубина буфера свечей на пару/tf
AGGTRADE_WINDOW  = 30.0         # секунд для аккумуляции объёма
STOPHUNT_MULT    = 15.0         # объём > avg * mult → Stop Hunt
EMA_ALPHA        = 0.10         # сглаживание avg объёма AggTrade
RECONNECT_BASE   = 2.0          # базовая пауза реконнекта (сек)
RECONNECT_MAX    = 60.0         # максимальная пауза реконнекта
PING_INTERVAL    = 20.0         # heartbeat интервал
READ_TIMEOUT     = float(os.getenv("AMR_WS_READ_TIMEOUT_SEC", "180"))
LISTEN_KEY_TTL   = 30 * 60      # продление listen key каждые 30 мин
MAX_STREAMS_PER_CONN = 200      # лимит Binance на combined stream

# Корреляционная группа альтов (для TREND режима)
CORR_GROUP = {
    "SOLUSDT", "BNBUSDT", "LINKUSDT", "AVAXUSDT",
    "DOTUSDT", "MATICUSDT", "ADAUSDT", "XRPUSDT",
    "LTCUSDT", "ATOMUSDT",
}


def _to_binance_symbol(symbol: str) -> str:
    return (
        symbol.upper()
        .replace("/", "")
        .replace(":USDT", "")
        .replace(":BTC", "")
        .replace(":BUSD", "")
    )


# ─────────────────────────────────────────────────────────────────────────────
# Data structures
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class Candle:
    open_time: int
    open:      float
    high:      float
    low:       float
    close:     float
    volume:    float
    closed:    bool = False
    taker_buy_vol: float = 0.0
    delta:     float = 0.0
    cvd:       float = 0.0

    def to_dict(self) -> dict:
        return {
            "open_time": self.open_time,
            "open":   self.open,
            "high":   self.high,
            "low":    self.low,
            "close":  self.close,
            "volume": self.volume,
            "taker_buy_vol": self.taker_buy_vol,
            "delta":  self.delta,
            "cvd":    self.cvd,
        }

    def update_from_ws(self, k: dict):
        """Обновляет незакрытую свечу из WS kline события."""
        self.high   = max(self.high, float(k["h"]))
        self.low    = min(self.low,  float(k["l"]))
        self.close  = float(k["c"])
        self.volume = float(k["v"])
        self.taker_buy_vol = float(k.get("V", 0.0))
        self.delta  = 2 * self.taker_buy_vol - self.volume


@dataclass
class TickData:
    """Текущие bid/ask/spread из bookTicker."""
    symbol:     str
    bid:        float = 0.0
    ask:        float = 0.0
    spread_pct: float = 0.0    # (ask-bid)/mid * 100
    bid_qty:    float = 0.0
    ask_qty:    float = 0.0


@dataclass
class AggTrade:
    ts:      float   # unix timestamp
    volume:  float
    is_sell: bool    # True = продавец-агрессор


@dataclass
class AggTradeAccum:
    """
    Скользящее окно AggTrade за AGGTRADE_WINDOW секунд.
    Раздельный учёт buy/sell объёма для Stop Hunt детектора.
    """
    _trades:      deque = field(default_factory=lambda: deque(maxlen=10000))
    _avg_buy:     float = 0.0
    _avg_sell:    float = 0.0
    _n_updates:   int   = 0

    def add(self, ts: float, volume: float, is_sell: bool):
        # Игнорируем сделки старше окна (не нарушают порядок deque)
        if time.time() - ts > AGGTRADE_WINDOW:
            return
        self._trades.append(AggTrade(ts, volume, is_sell))

    def _purge(self, now: float):
        cutoff = now - AGGTRADE_WINDOW
        while self._trades and self._trades[0].ts < cutoff:
            self._trades.popleft()

    def buy_vol(self, now: float) -> float:
        self._purge(now)
        return sum(t.volume for t in self._trades if not t.is_sell)

    def sell_vol(self, now: float) -> float:
        self._purge(now)
        return sum(t.volume for t in self._trades if t.is_sell)

    def update_ema(self, now: float):
        """Обновляет EMA средних объёмов (вызывать раз в секунду)."""
        bv = self.buy_vol(now)
        sv = self.sell_vol(now)
        if self._n_updates == 0:
            self._avg_buy  = bv
            self._avg_sell = sv
        else:
            self._avg_buy  = EMA_ALPHA * bv  + (1 - EMA_ALPHA) * self._avg_buy
            self._avg_sell = EMA_ALPHA * sv  + (1 - EMA_ALPHA) * self._avg_sell
        self._n_updates += 1

    @property
    def avg_buy(self)  -> float: return self._avg_buy
    @property
    def avg_sell(self) -> float: return self._avg_sell
    @property
    def ready(self)    -> bool:  return self._n_updates >= 10


# ─────────────────────────────────────────────────────────────────────────────
# Market State
# ─────────────────────────────────────────────────────────────────────────────

class MarketState:
    """
    Центральное хранилище всех рыночных данных.
    Единственный поток — asyncio event loop. Никаких locks не нужно.
    """

    def __init__(self, symbols: list[str]):
        self.symbols = [s.upper() for s in symbols]

        # ── Свечи ────────────────────────────────────────────────────────────
        # symbol → tf → deque[Candle] (закрытые)
        self.candles: dict[str, dict[str, deque]] = {
            s: {
                "5m":  deque(maxlen=MAX_CANDLES),
                "15m": deque(maxlen=MAX_CANDLES),
            }
            for s in self.symbols
        }
        # symbol → tf → Candle | None (текущая незакрытая)
        self.live_candle: dict[str, dict[str, Optional[Candle]]] = {
            s: {"5m": None, "15m": None} for s in self.symbols
        }

        # ── Tick / funding ────────────────────────────────────────────────────
        self.tick:         dict[str, TickData] = {s: TickData(s) for s in self.symbols}
        self.funding_rate: dict[str, float]    = {s: 0.0         for s in self.symbols}
        self.mark_price:   dict[str, float]    = {s: 0.0         for s in self.symbols}

        # ── AggTrade ──────────────────────────────────────────────────────────
        self.aggtrade: dict[str, AggTradeAccum] = {
            s: AggTradeAccum() for s in self.symbols
        }

        # ── Позиции / корреляция ──────────────────────────────────────────────
        self.positions:  dict[str, Optional[str]] = {s: None for s in self.symbols}
        self.open_longs:  int = 0
        self.open_shorts: int = 0

        # ── Callbacks ────────────────────────────────────────────────────────
        self._on_candle_close: list[Callable] = []
        self._on_stop_hunt:    list[Callable] = []
        self._on_order_update: list[Callable] = []
        self._on_tick:         list[Callable] = []
        self._on_markprice:    list[Callable] = []

    # ── Callback registration ─────────────────────────────────────────────────

    def on_candle_close(self, cb: Callable):
        """cb(symbol: str, tf: str, candle: Candle)"""
        self._on_candle_close.append(cb)

    def on_stop_hunt(self, cb: Callable):
        """cb(symbol: str, direction: str, vol: float, avg: float)"""
        self._on_stop_hunt.append(cb)

    def on_order_update(self, cb: Callable):
        """cb(event: dict)"""
        self._on_order_update.append(cb)

    def on_tick(self, cb: Callable):
        """cb(symbol: str, tick: TickData)"""
        self._on_tick.append(cb)

    def on_markprice(self, cb: Callable):
        """cb(symbol: str, mark_price: float)"""
        self._on_markprice.append(cb)

    # ── Candle management ─────────────────────────────────────────────────────

    def push_candle(self, symbol: str, tf: str, k: dict, closed: bool):
        """
        Обновляет буфер свечей.
        closed=True  → добавляет в deque и вызывает on_candle_close callbacks.
        closed=False → обновляет live_candle.
        """
        if symbol not in self.candles:
            return

        if closed:
            deque_buf = self.candles[symbol][tf]
            if any(c.open_time == int(k["t"]) for c in deque_buf):
                logger.debug(f"[AMR WS] duplicate closed candle ignored: {symbol} {tf} t={k['t']}")
                return

            v_val = float(k["v"])
            V_val = float(k.get("V", 0.0))
            delta_val = 2 * V_val - v_val
            prev_cvd = deque_buf[-1].cvd if deque_buf else 0.0
            cvd_val = prev_cvd + delta_val

            candle = Candle(
                open_time = int(k["t"]),
                open      = float(k["o"]),
                high      = float(k["h"]),
                low       = float(k["l"]),
                close     = float(k["c"]),
                volume    = v_val,
                closed    = True,
                taker_buy_vol = V_val,
                delta     = delta_val,
                cvd       = cvd_val,
            )
            self.candles[symbol][tf].append(candle)
            self.live_candle[symbol][tf] = None

            for cb in self._on_candle_close:
                try:
                    res = cb(symbol, tf, candle)
                    if asyncio.iscoroutine(res):
                        asyncio.ensure_future(res)
                except Exception as e:
                    logger.error(f"Callback error: {e}", exc_info=True)

        else:
            live = self.live_candle[symbol][tf]
            if live is None or live.open_time != int(k["t"]):
                # Новая свеча
                v_val = float(k["v"])
                V_val = float(k.get("V", 0.0))
                delta_val = 2 * V_val - v_val
                self.live_candle[symbol][tf] = Candle(
                    open_time = int(k["t"]),
                    open      = float(k["o"]),
                    high      = float(k["h"]),
                    low       = float(k["l"]),
                    close     = float(k["c"]),
                    volume    = v_val,
                    closed    = False,
                    taker_buy_vol = V_val,
                    delta     = delta_val,
                )
            else:
                live.update_from_ws(k)

    def get_closed_candles(self, symbol: str, tf: str) -> list[dict]:
        """Только закрытые свечи (для индикаторов без lookahead)."""
        return [c.to_dict() for c in self.candles[symbol][tf]]

    def get_candles_with_live(self, symbol: str, tf: str) -> list[dict]:
        """Закрытые + текущая незакрытая (для live scoring)."""
        closed = self.get_closed_candles(symbol, tf)
        live   = self.live_candle[symbol][tf]
        if live:
            # Dynamically compute CVD for the live candle based on the last closed candle
            prev_cvd = closed[-1].get("cvd", 0.0) if closed else 0.0
            live_dict = live.to_dict()
            live_dict["cvd"] = prev_cvd + live.delta
            closed.append(live_dict)
        return closed

    def candle_count(self, symbol: str, tf: str) -> int:
        return len(self.candles[symbol][tf])

    # ── AggTrade / Stop Hunt ──────────────────────────────────────────────────

    def push_aggtrade(self, symbol: str, volume: float, is_sell: bool):
        """Добавляет сделку и проверяет Stop Hunt."""
        if symbol not in self.aggtrade:
            return
        now = time.time()
        acc = self.aggtrade[symbol]
        acc.add(now, volume, is_sell)

        if not acc.ready:
            return

        pos = self.positions.get(symbol)
        if pos is None:
            return

        sell_vol = acc.sell_vol(now)
        buy_vol  = acc.buy_vol(now)

        if pos == "long" and acc.avg_sell > 0:
            if sell_vol > acc.avg_sell * STOPHUNT_MULT:
                for cb in self._on_stop_hunt:
                    try:
                        res = cb(symbol, "sell_sweep", sell_vol, acc.avg_sell)
                        if asyncio.iscoroutine(res):
                            asyncio.ensure_future(res)
                    except Exception as e:
                        logger.error(f"Callback error: {e}", exc_info=True)

        elif pos == "short" and acc.avg_buy > 0:
            if buy_vol > acc.avg_buy * STOPHUNT_MULT:
                for cb in self._on_stop_hunt:
                    try:
                        res = cb(symbol, "buy_sweep", buy_vol, acc.avg_buy)
                        if asyncio.iscoroutine(res):
                            asyncio.ensure_future(res)
                    except Exception as e:
                        logger.error(f"Callback error: {e}", exc_info=True)

    def update_aggtrade_ema(self):
        """Вызывать раз в секунду для обновления EMA средних."""
        now = time.time()
        for acc in self.aggtrade.values():
            acc.update_ema(now)

    # ── Tick ─────────────────────────────────────────────────────────────────

    def push_book_ticker(self, symbol: str, bid: float, ask: float, bid_qty: float = 0.0, ask_qty: float = 0.0):
        if symbol not in self.tick:
            return
        tick = self.tick[symbol]
        tick.bid = bid
        tick.ask = ask
        tick.bid_qty = bid_qty
        tick.ask_qty = ask_qty
        mid = (bid + ask) / 2
        tick.spread_pct = (ask - bid) / mid * 100 if mid > 0 else 0.0

        for cb in self._on_tick:
            try:
                res = cb(symbol, tick)
                if asyncio.iscoroutine(res):
                    asyncio.ensure_future(res)
            except Exception as e:
                logger.error(f"Callback error: {e}", exc_info=True)

    # ── Funding ───────────────────────────────────────────────────────────────

    def push_funding(self, symbol: str, rate: float):
        if symbol in self.funding_rate:
            self.funding_rate[symbol] = rate

    # ── Positions / Correlation ───────────────────────────────────────────────

    def set_position(self, symbol: str, side: Optional[str]):
        """
        Обновляет позицию и корреляционные счётчики.
        side: "long" | "short" | None
        """
        old = self.positions.get(symbol)
        if old == "long":  self.open_longs  = max(0, self.open_longs  - 1)
        if old == "short": self.open_shorts = max(0, self.open_shorts - 1)

        self.positions[symbol] = side

        if side == "long":  self.open_longs  += 1
        if side == "short": self.open_shorts += 1

        logger.info(f"Position: {symbol} → {side} "
                    f"(longs={self.open_longs} shorts={self.open_shorts})")

    def can_open(self, side: str, symbol: str, is_trend: bool) -> tuple[bool, str]:
        """
        Корреляционный фильтр из стратегии v3.3-final.
        Returns (allowed, reason).
        """
        total = sum(1 for v in self.positions.values() if v is not None)
        if total >= 4:
            return False, f"max_positions:4 total={total}"

        if side == "long"  and self.open_longs  >= 2:
            return False, f"max_longs:2 open={self.open_longs}"
        if side == "short" and self.open_shorts >= 2:
            return False, f"max_shorts:2 open={self.open_shorts}"

        # TREND: max 2 альта суммарно
        if is_trend and symbol in CORR_GROUP:
            alt_open = sum(
                1 for s, v in self.positions.items()
                if v is not None and s in CORR_GROUP
            )
            if alt_open >= 2:
                return False, f"trend_alt_limit:2 alts_open={alt_open}"

        return True, "ok"

    def get_rvol(self, symbol: str, tf: str = "5m", period: int = 20) -> float:
        """RVOL = volume текущей свечи / среднее последних period свечей."""
        buf = self.candles[symbol][tf]
        if len(buf) < 5:
            return 1.0
        recent  = list(buf)[-period:]
        avg_vol = sum(c.volume for c in recent) / len(recent)
        live    = self.live_candle[symbol][tf]
        cur_vol = live.volume if live else (buf[-1].volume if buf else 0.0)
        return cur_vol / avg_vol if avg_vol > 0 else 1.0


# ─────────────────────────────────────────────────────────────────────────────
# WebSocket Connection (с backoff-реконнектом)
# ─────────────────────────────────────────────────────────────────────────────

class WSConnection:
    """
    Один WebSocket-коннект с авто-реконнектом.
    Поддерживает combined streams (до 200 потоков).
    """

    def __init__(self, name: str, url: Union[str, Callable], handler: Callable):
        self.name    = name
        self.url     = url
        self.handler = handler
        self._running = False
        self._delay   = RECONNECT_BASE

    async def run(self):
        self._running = True
        while self._running:
            try:
                if callable(self.url):
                    if asyncio.iscoroutinefunction(self.url):
                        current_url = await self.url()
                    else:
                        current_url = self.url()
                else:
                    current_url = self.url

                logger.info(f"[{self.name}] connecting → {current_url[:80]}...")
                timeout = aiohttp.ClientTimeout(total=None, sock_read=90)
                async with aiohttp.ClientSession(timeout=timeout) as sess:
                    async with sess.ws_connect(
                        current_url,
                        heartbeat=PING_INTERVAL,
                        max_msg_size=0,
                    ) as ws:
                        self._delay = RECONNECT_BASE  # сбрасываем backoff
                        logger.info(f"[{self.name}] connected")
                        while self._running:
                            try:
                                msg = await asyncio.wait_for(ws.receive(), timeout=READ_TIMEOUT)
                            except asyncio.TimeoutError:
                                logger.warning(f"[{self.name}] read timeout ({READ_TIMEOUT:.0f}s), forcing reconnect")
                                break

                            if not self._running:
                                return
                            if msg.type == aiohttp.WSMsgType.TEXT:
                                try:
                                    self.handler(json.loads(msg.data))
                                except Exception as e:
                                    logger.debug(f"[{self.name}] handler err: {e}")
                            elif msg.type in (
                                aiohttp.WSMsgType.CLOSE,
                                aiohttp.WSMsgType.ERROR,
                                aiohttp.WSMsgType.CLOSING,
                                aiohttp.WSMsgType.CLOSED,
                            ):
                                logger.warning(f"[{self.name}] ws closed: {msg.type}")
                                break

            except asyncio.CancelledError:
                self._running = False
                return
            except Exception as e:
                logger.warning(f"[{self.name}] error: {e}")

            if not self._running:
                return

            logger.info(f"[{self.name}] reconnect in {self._delay:.0f}s")
            await asyncio.sleep(self._delay)
            self._delay = min(self._delay * 2, RECONNECT_MAX)  # exponential backoff

    def stop(self):
        self._running = False


# ─────────────────────────────────────────────────────────────────────────────
# WebSocket Engine
# ─────────────────────────────────────────────────────────────────────────────

class WebSocketEngine:
    """
    Управляет всеми WS-подключениями к Binance USDM Futures.

    Пример использования:

        async def on_candle(symbol, tf, candle):
            if tf != "5m": return
            regime = get_regime(symbol, state.get_closed_candles(symbol, "15m"))
            score  = scoring.score(symbol, state.get_closed_candles(symbol, "5m"),
                                   regime, state.funding_rate[symbol],
                                   state.tick[symbol].spread_pct)
            signal = get_entry_signal(symbol, state.get_closed_candles(symbol,"5m"),
                                      regime, score)
            if signal.valid:
                allowed, reason = state.can_open(signal.side, symbol,
                                                 "TREND" in regime.regime)
                if allowed:
                    await executor.open(signal)

        async def on_stophunt(symbol, direction, vol, avg):
            logger.warning(f"STOP HUNT {symbol} {direction} vol={vol:.2f} avg={avg:.2f}")
            await executor.force_close(symbol, reason="stop_hunt")

        engine = WebSocketEngine(
            symbols          = SYMBOLS,
            api_key          = os.getenv("BINANCE_API_KEY"),
            on_candle_close  = on_candle,
            on_stop_hunt     = on_stophunt,
            on_order_update  = on_order,
        )
        state = engine.state
        await engine.start()
    """

    def __init__(
        self,
        symbols:          list[str],
        api_key:          str = "",
        api_secret:       str = "",
        on_candle_close:  Optional[Callable] = None,
        on_stop_hunt:     Optional[Callable] = None,
        on_order_update:  Optional[Callable] = None,
        on_tick:          Optional[Callable] = None,
        on_markprice:     Optional[Callable] = None,
        warmup_candles:   int  = MAX_CANDLES,
        tfs:              list = None,
    ):
        self.symbols        = [s.upper() for s in symbols]
        self.symbol_to_binance = {s: _to_binance_symbol(s) for s in self.symbols}
        self.binance_to_symbol = {v: k for k, v in self.symbol_to_binance.items()}
        self.api_key        = api_key
        self.api_secret     = api_secret
        self.warmup_candles = warmup_candles
        self.tfs            = tfs or ["5m", "15m"]

        self.state = MarketState(self.symbols)

        if on_candle_close: self.state.on_candle_close(on_candle_close)
        if on_stop_hunt:    self.state.on_stop_hunt(on_stop_hunt)
        if on_order_update: self.state.on_order_update(on_order_update)
        if on_tick:         self.state.on_tick(on_tick)
        if on_markprice:    self.state.on_markprice(on_markprice)

        self._listen_key: Optional[str] = None
        self._conns:      list[WSConnection] = []
        self._tasks:      list[asyncio.Task] = []
        self._running:    bool = False

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    async def start(self):
        """Запускает warmup + все WS-потоки."""
        self._running = True
        logger.info(f"WebSocketEngine starting: {len(self.symbols)} symbols")

        await self._warmup()
        await self._start_streams()

        self._tasks.append(asyncio.create_task(self._gap_recovery_loop()))

        logger.info("WebSocketEngine: all streams running")

    async def stop(self):
        self._running = False
        for conn in self._conns:
            conn.stop()
        for task in self._tasks:
            task.cancel()
        if self._listen_key and self.api_key:
            await self._delete_listen_key()
        logger.info("WebSocketEngine stopped")

    # ── REST Warmup ───────────────────────────────────────────────────────────

    async def _warmup(self):
        """
        Загружает исторические свечи через REST до подключения WS.
        Без этого первые N баров индикаторы будут некорректны.
        """
        logger.info(f"Warmup: loading {self.warmup_candles} candles per symbol/tf...")
        sem = asyncio.Semaphore(5)  # не более 5 параллельных запросов

        async def fetch_one(session, symbol, tf):
            async with sem:
                try:
                    binance_symbol = self.symbol_to_binance.get(symbol, _to_binance_symbol(symbol))
                    url    = f"{REST_BASE}/fapi/v1/klines"
                    params = {
                        "symbol":   binance_symbol,
                        "interval": tf,
                        "limit":    self.warmup_candles,
                    }
                    async with session.get(url, params=params) as resp:
                        rows = await resp.json()

                    if not isinstance(rows, list):
                        logger.warning(f"Warmup {symbol} {tf}: API error response: {rows}")
                        return

                    # Все кроме последней (она незакрыта)
                    for row in rows[:-1]:
                        k = {
                            "t": row[0], "o": row[1], "h": row[2],
                            "l": row[3], "c": row[4], "v": row[5],
                            "V": row[9],
                        }
                        self.state.push_candle(symbol, tf, k, closed=True)

                    logger.debug(f"Warmup {symbol} {tf}: {len(rows)-1} candles")
                except Exception as e:
                    logger.error(f"Warmup failed {symbol} {tf}: {e}")

        async with aiohttp.ClientSession() as session:
            tasks = [
                fetch_one(session, s, tf)
                for s in self.symbols
                for tf in self.tfs
            ]
            for chunk in _chunk(tasks, 5):
                await asyncio.gather(*chunk)
                await asyncio.sleep(0.1)

        total = sum(
            self.state.candle_count(s, tf)
            for s in self.symbols for tf in self.tfs
        )
        logger.info(f"Warmup done: {total} candles loaded")

    # ── Stream builders ───────────────────────────────────────────────────────

    async def _start_streams(self):
        """Создаёт и запускает все WS-соединения."""

        # 1. Klines (5m + 15m) — может быть несколько коннектов при >200 пар
        kline_streams = [
            f"{self.symbol_to_binance[s].lower()}@kline_{tf}"
            for s in self.symbols
            for tf in self.tfs
        ]
        for chunk in _chunk(kline_streams, MAX_STREAMS_PER_CONN):
            conn = WSConnection(
                name    = f"klines[{len(self._conns)}]",
                url     = WSS_MARKET_COMBINED + "/".join(chunk),
                handler = self._handle_kline,
            )
            self._conns.append(conn)

        # 2. Mark Price (все пары, 1 сек)
        conn = WSConnection(
            name    = "markprice",
            url     = WSS_MARKET_COMBINED + "!markPrice@arr@1s",
            handler = self._handle_markprice,
        )
        self._conns.append(conn)

        # 3. Book Ticker (bid/ask/spread, realtime)
        book_streams = [f"{self.symbol_to_binance[s].lower()}@bookTicker" for s in self.symbols]
        for chunk in _chunk(book_streams, MAX_STREAMS_PER_CONN):
            conn = WSConnection(
                name    = f"bookticker[{len(self._conns)}]",
                url     = WSS_PUBLIC_COMBINED + "/".join(chunk),
                handler = self._handle_book_ticker,
            )
            self._conns.append(conn)

        # 4. AggTrade (Stop Hunt)
        agg_streams = [f"{self.symbol_to_binance[s].lower()}@aggTrade" for s in self.symbols]
        for chunk in _chunk(agg_streams, MAX_STREAMS_PER_CONN):
            conn = WSConnection(
                name    = f"aggtrade[{len(self._conns)}]",
                url     = WSS_MARKET_COMBINED + "/".join(chunk),
                handler = self._handle_aggtrade,
            )
            self._conns.append(conn)

        # 5. User Data Stream (опционально)
        if self.api_key:
            async def get_userdata_url():
                if not self._listen_key:
                    self._listen_key = await self._create_listen_key()
                else:
                    try:
                        async with aiohttp.ClientSession() as sess:
                            headers = {"X-MBX-APIKEY": self.api_key}
                            async with sess.put(
                                f"{REST_BASE}/fapi/v1/listenKey",
                                headers=headers,
                                params={"listenKey": self._listen_key},
                            ) as resp:
                                if resp.status != 200:
                                    logger.warning("[AMR WS] failed to refresh listen key on reconnect, recreating")
                                    self._listen_key = await self._create_listen_key()
                    except Exception as exc:
                        logger.warning("[AMR WS] listen key validation failed: %s, recreating", exc)
                        self._listen_key = await self._create_listen_key()
                return f"{WSS_PRIVATE_WS}?listenKey={self._listen_key}&events=ORDER_TRADE_UPDATE/ACCOUNT_UPDATE"

            try:
                self._listen_key = await self._create_listen_key()
                conn = WSConnection(
                    name    = "userdata",
                    url     = get_userdata_url,
                    handler = self._handle_userdata,
                )
                self._conns.append(conn)
                self._tasks.append(asyncio.create_task(self._keepalive_listen_key()))
            except Exception as e:
                logger.error(f"User Data Stream failed: {e}")

        # Запускаем все соединения
        for conn in self._conns:
            self._tasks.append(asyncio.create_task(conn.run()))

        # EMA обновление AggTrade раз в секунду
        self._tasks.append(asyncio.create_task(self._aggtrade_ema_loop()))

        await asyncio.gather(*self._tasks, return_exceptions=True)

    # ── Handlers ─────────────────────────────────────────────────────────────

    def _handle_kline(self, msg: dict):
        """
        Обрабатывает kline событие из combined stream.
        Структура: {"stream": "btcusdt@kline_5m", "data": {...}}
        """
        data = msg.get("data", msg)
        if data.get("e") != "kline":
            return
        symbol = self.binance_to_symbol.get(data["s"], data["s"])
        k      = data["k"]
        tf     = k["i"]        # "5m" | "15m"
        closed = bool(k["x"])  # True = свеча закрыта

        if tf not in self.tfs:
            return

        self.state.push_candle(symbol, tf, k, closed=closed)

    def _handle_markprice(self, msg: dict):
        """
        Обрабатывает !markPrice@arr — массив всех пар.
        Структура: {"data": [{"s": "BTCUSDT", "r": "0.00010000", ...}, ...]}
        """
        data = msg.get("data", msg)
        items = data if isinstance(data, list) else data.get("data", [])
        for item in items:
            sym  = self.binance_to_symbol.get(item.get("s", ""), item.get("s", ""))
            rate = item.get("r", "0")
            if sym in self.state.funding_rate:
                self.state.push_funding(sym, float(rate))
            mark = float(item.get("p") or 0.0)
            if sym in self.state.mark_price and mark > 0:
                self.state.mark_price[sym] = mark
                for cb in self.state._on_markprice:
                    try:
                        cb(sym, mark)
                    except Exception as exc:
                        logger.debug("markprice callback failed %s: %s", sym, exc)

    def _handle_book_ticker(self, msg: dict):
        """
        Обрабатывает bookTicker — лучшие bid/ask.
        Структура: {"data": {"s": "BTCUSDT", "b": "50000.00", "B": "1.23", "a": "50000.10", "A": "4.56"}}
        """
        data = msg.get("data", msg)
        sym  = self.binance_to_symbol.get(data.get("s", ""), data.get("s", ""))
        bid  = float(data.get("b", 0))
        ask  = float(data.get("a", 0))
        bid_qty = float(data.get("B", 0))
        ask_qty = float(data.get("A", 0))
        if sym and bid > 0 and ask > 0:
            self.state.push_book_ticker(sym, bid, ask, bid_qty, ask_qty)

    def _handle_aggtrade(self, msg: dict):
        """
        Обрабатывает aggTrade.
        "m": True = maker is buyer = market sell агрессор.
        """
        data    = msg.get("data", msg)
        if data.get("e") != "aggTrade":
            return
        symbol  = self.binance_to_symbol.get(data["s"], data["s"])
        volume  = float(data["q"])
        is_sell = bool(data["m"])   # maker=buyer → агрессивная продажа
        self.state.push_aggtrade(symbol, volume, is_sell)

    def _handle_userdata(self, msg: dict):
        """
        Обрабатывает User Data Stream события.
        ORDER_TRADE_UPDATE → обновляет позиции и корреляционный счётчик.
        """
        data  = msg.get("data", msg)
        event = data.get("e", "")

        if event == "ORDER_TRADE_UPDATE":
            order  = data.get("o", {})
            symbol = self.binance_to_symbol.get(order.get("s", ""), order.get("s", ""))
            status = order.get("X", "")   # FILLED | CANCELED | NEW | ...
            side   = order.get("S", "")   # BUY | SELL
            reduce = order.get("R", False) # reduce-only = закрытие

            if status in ("FILLED", "PARTIALLY_FILLED"):
                exec_qty = float(order.get("z", 0.0))  # Исполненный объем на данный момент
                if reduce:
                    # Если это тейк/стоп, мы не стираем позицию, а просто логируем. 
                    # Реальное удаление будет только если ACCOUNT_UPDATE обнулит позицию
                    # Но на всякий случай можно удалять только если STATUS == FILLED (полное закрытие)
                    if status == "FILLED":
                        self.state.set_position(symbol, None)
                else:
                    pos_side = "long" if side == "BUY" else "short"
                    self.state.set_position(symbol, pos_side)

            for cb in self.state._on_order_update:
                try:
                    res = cb(data)
                    if asyncio.iscoroutine(res):
                        asyncio.ensure_future(res)
                except Exception as e:
                    logger.error(f"Callback error: {e}", exc_info=True)

        elif event == "ACCOUNT_UPDATE":
            # Можно добавить синхронизацию баланса если нужно
            logger.debug(f"ACCOUNT_UPDATE: {data.get('a', {})}")

    # ── AggTrade EMA loop ─────────────────────────────────────────────────────

    async def _aggtrade_ema_loop(self):
        """Обновляет EMA средних объёмов AggTrade раз в секунду."""
        while self._running:
            await asyncio.sleep(1.0)
            self.state.update_aggtrade_ema()

    # ── Listen Key management ─────────────────────────────────────────────────

    async def _create_listen_key(self) -> str:
        async with aiohttp.ClientSession() as sess:
            headers = {"X-MBX-APIKEY": self.api_key}
            async with sess.post(
                f"{REST_BASE}/fapi/v1/listenKey", headers=headers
            ) as resp:
                data = await resp.json()
                key  = data.get("listenKey", "")
                if not key:
                    raise RuntimeError(f"No listenKey in response: {data}")
                logger.info(f"Listen key created: {key[:20]}...")
                return key

    async def _delete_listen_key(self):
        try:
            async with aiohttp.ClientSession() as sess:
                headers = {"X-MBX-APIKEY": self.api_key}
                await sess.delete(
                    f"{REST_BASE}/fapi/v1/listenKey",
                    headers=headers,
                    params={"listenKey": self._listen_key},
                )
            logger.info("Listen key deleted")
        except Exception as e:
            logger.debug(f"Delete listen key error: {e}")

    async def _keepalive_listen_key(self):
        """Продлевает listen key каждые LISTEN_KEY_TTL секунд с обработкой сбоев."""
        while self._running:
            await asyncio.sleep(LISTEN_KEY_TTL)
            if not self._running:
                break
            
            # Цикл повторных попыток при сбоях сети
            success = False
            for attempt in range(3):
                if not self._running:
                    break
                try:
                    async with aiohttp.ClientSession() as sess:
                        headers = {"X-MBX-APIKEY": self.api_key}
                        async with sess.put(
                            f"{REST_BASE}/fapi/v1/listenKey",
                            headers=headers,
                            params={"listenKey": self._listen_key},
                        ) as resp:
                            if resp.status == 200:
                                logger.debug("Listen key refreshed")
                                success = True
                                break
                            else:
                                logger.warning(f"Listen key refresh: status={resp.status}")
                except Exception as e:
                    logger.warning(f"Listen key keepalive error (attempt {attempt+1}/3): {e}")
                
                if not success:
                    # Ждем 60 секунд перед следующей попыткой
                    await asyncio.sleep(60.0)

    async def _gap_recovery_loop(self):
        """Фоновый цикл проверки и восстановления пропущенных свечей (Gap Recovery)."""
        logger.info("[AMR WS] Gap recovery loop started")
        while self._running:
            await asyncio.sleep(60.0) # проверка каждую минуту
            if not self._running:
                break
            try:
                await self._perform_gap_check()
            except Exception as e:
                logger.error(f"[AMR WS] Gap recovery error: {e}")

    async def _perform_gap_check(self):
        now_ms = int(time.time() * 1000)
        _gap_sem = asyncio.Semaphore(3)  # Max 3 concurrent REST recovery requests
        async with aiohttp.ClientSession() as session:
            for symbol in self.symbols:
                for tf in self.tfs:
                     buf = self.state.candles[symbol][tf]
                     if not buf:
                         continue
                     last_candle = buf[-1]
                     tf_minutes = 5 if tf == "5m" else 15
                     gap_threshold_ms = tf_minutes * 60 * 1000 * 1.5 # 1.5 свечи
                     if (now_ms - last_candle.open_time) > gap_threshold_ms:
                         async with _gap_sem:
                             binance_symbol = self.symbol_to_binance.get(symbol, _to_binance_symbol(symbol))
                             logger.warning(
                                 f"[AMR WS] Gap detected for {symbol} {tf} (last open={last_candle.open_time}, now={now_ms}). "
                                 f"Fetching missing candles from REST..."
                             )
                             url = f"{REST_BASE}/fapi/v1/klines"
                             params = {
                                 "symbol": binance_symbol,
                                 "interval": tf,
                                 "startTime": last_candle.open_time + 1000,
                                 "limit": 100,
                             }
                             try:
                                 async with session.get(url, params=params) as resp:
                                     rows = await resp.json()
                                 if isinstance(rows, list) and rows:
                                     for row in rows[:-1]: # все кроме последней незакрытой
                                         k = {
                                             "t": row[0], "o": row[1], "h": row[2],
                                             "l": row[3], "c": row[4], "v": row[5],
                                             "V": row[9],
                                         }
                                         self.state.push_candle(symbol, tf, k, closed=True)
                                     logger.info(f"[AMR WS] Gap recovered for {symbol} {tf}: loaded {len(rows)-1} candles")
                                     await asyncio.sleep(0.2)  # Rate limit protection
                             except Exception as err:
                                 logger.error(f"[AMR WS] Failed to recover gap for {symbol} {tf}: {err}")


# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────

def _chunk(lst: list, size: int):
    """Делит список на части по size элементов."""
    for i in range(0, len(lst), size):
        yield lst[i: i + size]




# ─────────────────────────────────────────────────────────────────────────────
# Tests (без реального WS, тестируем state и логику)
# ─────────────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import random
    random.seed(42)

    async def run_tests():

        # ── TEST 1: MarketState — push_candle ─────────────────────────────────
        print("=" * 60)
        print("TEST 1: MarketState — буфер свечей")
        print("=" * 60)
        state = MarketState(["BTCUSDT", "ETHUSDT"])

        close_events = []
        def on_close(sym, tf, candle):
            close_events.append((sym, tf, candle.close))

        state.on_candle_close(on_close)

        # Пушим 5 закрытых свечей
        for i in range(5):
            k = {"t": i*300000, "o": 100+i, "h": 101+i,
                 "l": 99+i, "c": 100.5+i, "v": 1000+i*100}
            state.push_candle("BTCUSDT", "5m", k, closed=True)

        await asyncio.sleep(0)  # дать шанс future отработать

        closed = state.get_closed_candles("BTCUSDT", "5m")
        print(f"  Закрытых свечей: {len(closed)}")
        print(f"  Последняя close: {closed[-1]['close']}")
        assert len(closed) == 5
        assert len(close_events) == 5
        print(f"  on_candle_close вызван: {len(close_events)} раз")
        print("  ✓ PASS")

        # ── TEST 2: Live candle update ────────────────────────────────────────
        print()
        print("=" * 60)
        print("TEST 2: Live candle (незакрытая свеча)")
        print("=" * 60)
        k_live = {"t": 5*300000, "o": 105, "h": 107, "l": 104, "c": 106, "v": 500}
        state.push_candle("BTCUSDT", "5m", k_live, closed=False)

        live = state.live_candle["BTCUSDT"]["5m"]
        print(f"  Live candle close: {live.close}")
        print(f"  Live candle high:  {live.high}")

        # Обновление той же свечи (новый тик)
        k_live2 = {"t": 5*300000, "o": 105, "h": 108, "l": 104, "c": 107, "v": 600}
        state.push_candle("BTCUSDT", "5m", k_live2, closed=False)
        live2 = state.live_candle["BTCUSDT"]["5m"]
        print(f"  После обновления close: {live2.close} high: {live2.high}")
        assert live2.high == 108
        assert live2.close == 107

        candles_with_live = state.get_candles_with_live("BTCUSDT", "5m")
        print(f"  get_candles_with_live: {len(candles_with_live)} свечей")
        assert len(candles_with_live) == 6  # 5 closed + 1 live
        print("  ✓ PASS")

        # ── TEST 3: AggTrade аккумулятор ─────────────────────────────────────
        print()
        print("=" * 60)
        print("TEST 3: AggTrade аккумулятор (30-сек окно)")
        print("=" * 60)
        acc = AggTradeAccum()
        now = time.time()

        # 10 buy + 10 sell в пределах окна
        for i in range(10):
            acc.add(now - i * 2, 100.0, is_sell=False)  # buy
            acc.add(now - i * 2, 150.0, is_sell=True)   # sell

        buy  = acc.buy_vol(now)
        sell = acc.sell_vol(now)
        print(f"  Buy vol  (30s): {buy:.0f}")
        print(f"  Sell vol (30s): {sell:.0f}")
        assert abs(buy  - 1000.0) < 1.0
        assert abs(sell - 1500.0) < 1.0

        # Старые сделки должны выпасть из окна
        acc.add(now - 35, 9999.0, is_sell=False)  # за пределами окна
        buy_after = acc.buy_vol(now)
        print(f"  Buy vol после добавления старой сделки: {buy_after:.0f}")
        assert abs(buy_after - 1000.0) < 1.0, f"Старая сделка не выпала: {buy_after}"
        print("  ✓ PASS")

        # ── TEST 4: Stop Hunt детектор ────────────────────────────────────────
        print()
        print("=" * 60)
        print("TEST 4: Stop Hunt детектор")
        print("=" * 60)
        state2 = MarketState(["BTCUSDT"])
        state2.set_position("BTCUSDT", "long")

        hunt_events = []
        def on_hunt(sym, direction, vol, avg):
            hunt_events.append((sym, direction, vol, avg))
        state2.on_stop_hunt(on_hunt)

        # Создаём базовый avg через 15+ обновлений
        for _ in range(15):
            state2.aggtrade["BTCUSDT"].add(time.time(), 100.0, is_sell=True)
            state2.update_aggtrade_ema()

        # Большой sell spike (Stop Hunt)
        for _ in range(5):
            state2.push_aggtrade("BTCUSDT", volume=1000.0, is_sell=True)

        await asyncio.sleep(0)

        print(f"  avg_sell: {state2.aggtrade['BTCUSDT'].avg_sell:.2f}")
        print(f"  Stop Hunt событий: {len(hunt_events)}")
        print(f"  Events: {hunt_events[:2]}")
        assert len(hunt_events) > 0, "Stop Hunt не сработал"
        assert hunt_events[0][1] == "sell_sweep"
        print("  ✓ PASS")

        # ── TEST 5: Корреляционный фильтр ─────────────────────────────────
        print()
        print("=" * 60)
        print("TEST 5: Корреляционный фильтр (TREND режим)")
        print("=" * 60)
        ALL = ["BTCUSDT","ETHUSDT","SOLUSDT","BNBUSDT","LINKUSDT","AVAXUSDT"]

        # 5a: max 2 longs — третий блокируется
        s5a = MarketState(ALL)
        s5a.set_position("SOLUSDT", "long")
        s5a.set_position("BNBUSDT", "long")
        ok5a, r5a = s5a.can_open("long", "LINKUSDT", is_trend=True)
        print(f"  [5a] 3-й long: ok={ok5a} reason={r5a}")
        assert not ok5a and "max_longs" in r5a

        # 5b: alt_limit — 2 shorts по альтам в TREND блокирует 3-й альт-short
        s5b = MarketState(ALL)
        s5b.set_position("SOLUSDT", "short")
        s5b.set_position("BNBUSDT", "short")
        ok5b, r5b = s5b.can_open("short", "LINKUSDT", is_trend=True)
        print(f"  [5b] alt_limit (2 alt shorts в тренде): ok={ok5b} reason={r5b}")
        assert not ok5b and ("alt_limit" in r5b or "max_shorts" in r5b)

        # 5c: short во флэте при 2 longs — ОК (другая сторона)
        s5c = MarketState(ALL)
        s5c.set_position("SOLUSDT", "long")
        s5c.set_position("BNBUSDT", "long")
        ok5c, _ = s5c.can_open("short", "LINKUSDT", is_trend=False)
        print(f"  [5c] short во флэте при 2 longs: ok={ok5c}")
        assert ok5c

        # 5d: глобальный лимит 4 позиции
        s5d = MarketState(ALL)
        s5d.set_position("BTCUSDT",  "long")
        s5d.set_position("ETHUSDT",  "long")
        s5d.set_position("SOLUSDT",  "short")
        s5d.set_position("BNBUSDT",  "short")
        ok5d, r5d = s5d.can_open("long", "AVAXUSDT", is_trend=False)
        print(f"  [5d] 5-я позиция: ok={ok5d} reason={r5d}")
        assert not ok5d and "max_positions" in r5d
        print("  ✓ PASS")

        # ── TEST 6: Book ticker / spread ─────────────────────────────────────
        print()
        print("=" * 60)
        print("TEST 6: Book Ticker — spread расчёт")
        print("=" * 60)
        state4 = MarketState(["BTCUSDT"])
        state4.push_book_ticker("BTCUSDT", bid=50000.0, ask=50005.0)
        tick = state4.tick["BTCUSDT"]
        print(f"  Bid:        {tick.bid}")
        print(f"  Ask:        {tick.ask}")
        print(f"  Spread%:    {tick.spread_pct:.4f}%")
        assert abs(tick.spread_pct - 0.01) < 0.001
        print("  ✓ PASS")

        # ── TEST 7: RVOL расчёт ───────────────────────────────────────────────
        print()
        print("=" * 60)
        print("TEST 7: RVOL (relative volume)")
        print("=" * 60)
        state5 = MarketState(["BTCUSDT"])
        # Пушим 20 свечей с объёмом 1000
        for i in range(20):
            k = {"t": i*300000, "o": 100, "h": 101, "l": 99, "c": 100, "v": "1000"}
            state5.push_candle("BTCUSDT", "5m", k, closed=True)

        # Текущая свеча с объёмом 2000 (RVOL = 2.0)
        k_live = {"t": 20*300000, "o": 100, "h": 101, "l": 99, "c": 100, "v": "2000"}
        state5.push_candle("BTCUSDT", "5m", k_live, closed=False)

        rvol = state5.get_rvol("BTCUSDT", "5m")
        print(f"  RVOL при объёме 2×avg: {rvol:.2f}")
        assert abs(rvol - 2.0) < 0.1, f"RVOL должен быть ~2.0: {rvol}"
        print("  ✓ PASS")

        # ── TEST 8: WS handler parsing ────────────────────────────────────────
        print()
        print("=" * 60)
        print("TEST 8: WS message parsing (kline/markprice/aggtrade)")
        print("=" * 60)

        engine = WebSocketEngine(symbols=["BTCUSDT"], api_key="")

        # Kline message
        kline_msg = {
            "stream": "btcusdt@kline_5m",
            "data": {
                "e": "kline", "s": "BTCUSDT",
                "k": {
                    "t": 1700000000000, "o": "50000", "h": "50100",
                    "l": "49900", "c": "50050", "v": "100",
                    "i": "5m", "x": False
                }
            }
        }
        engine._handle_kline(kline_msg)
        live_k = engine.state.live_candle["BTCUSDT"]["5m"]
        print(f"  Kline parsed: close={live_k.close if live_k else 'None'}")
        assert live_k and live_k.close == 50050.0

        # Mark price message
        mp_msg = {
            "data": [
                {"s": "BTCUSDT", "r": "0.00015000", "p": "50025.50"},
                {"s": "ETHUSDT", "r": "-0.00005000", "p": "2500.00"},
            ]
        }
        engine._handle_markprice(mp_msg)
        print(f"  Funding BTCUSDT: {engine.state.funding_rate['BTCUSDT']:.5f}")
        assert abs(engine.state.funding_rate["BTCUSDT"] - 0.00015) < 1e-6
        assert abs(engine.state.mark_price["BTCUSDT"] - 50025.50) < 1e-6

        # Book ticker
        bt_msg = {"data": {"s": "BTCUSDT", "b": "50000.00", "a": "50002.50"}}
        engine._handle_book_ticker(bt_msg)
        print(f"  Spread BTCUSDT: {engine.state.tick['BTCUSDT'].spread_pct:.4f}%")
        assert engine.state.tick["BTCUSDT"].spread_pct > 0

        # AggTrade
        at_msg = {"data": {"e": "aggTrade", "s": "BTCUSDT", "q": "0.5", "m": True}}
        engine._handle_aggtrade(at_msg)
        print(f"  AggTrade processed (sell)")
        print("  ✓ PASS")

        print()
        print("✓ Все тесты пройдены. websocket_engine.py готов к production.")

    asyncio.run(run_tests())
