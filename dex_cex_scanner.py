"""
DEX/CEX Spread Scanner
======================
Этап 1: Сбор статистики расхождений цен Binance Futures vs DEX

Архитектура:
- Binance WS !markPrice@arr@1s  → цены всех USDM фьючерсов
- DexScreener REST polling       → цены на DEX (Solana, Arbitrum, BSC)
- SQLite                         → лог всех расхождений > порога
- Аналитика                      → куда тянется цена после расхождения

Запуск:
    pip install websockets aiohttp aiosqlite
    python dex_cex_scanner.py

Остановка: Ctrl+C
"""

import asyncio
import aiohttp
import aiosqlite
import websockets
import json
import time
import logging
import signal
import sys
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional

# ──────────────────────────────────────────────
# НАСТРОЙКИ
# ──────────────────────────────────────────────

SPREAD_THRESHOLD = 0.005          # 0.5% минимальный спред для логирования
POLL_INTERVAL_SEC = 2.0           # интервал опроса DexScreener (сек)
CLOSE_CHECK_DELAY_SEC = 30        # через сколько секунд проверять закрытие спреда
DB_PATH = "spreads.db"

# Фильтр по объёму на Binance Futures (24h USD)
MIN_VOLUME_USD = 1_000_000        # минимум $1M
MAX_VOLUME_USD = 100_000_000      # максимум $100M (исключаем топ-ликвидность)

# Символы которые исключаем принудительно
EXCLUDE_SYMBOLS = {
    "BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT", "XRPUSDT",
    "ADAUSDT", "DOGEUSDT", "AVAXUSDT", "DOTUSDT", "MATICUSDT",
    "USDCUSDT", "BUSDUSDT", "TUSDUSDT", "USDTUSDT",
}

# Сети для поиска на DexScreener
DEX_CHAINS = ["solana", "arbitrum", "bsc", "base"]

# Защита от коллизий тикеров
# Максимальное соотношение цен futures/dex — если выше, это другой токен
MAX_PRICE_RATIO = 5.0             # цены могут отличаться максимум в 5 раз

# Минимальная ликвидность DEX пула (USD) — отсекаем мёртвые и фейковые пулы
MIN_DEX_LIQUIDITY_USD = 100_000   # $100K минимум

# Минимальный объём DEX пула за 24h (USD) — исключаем "зомби" пулы
MIN_DEX_VOLUME_24H_USD = 10_000   # $10K за 24 часа

# ──────────────────────────────────────────────
# ЛОГИРОВАНИЕ
# ──────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler("scanner.log"),
        logging.StreamHandler(sys.stdout),
    ],
)
log = logging.getLogger("scanner")

# ──────────────────────────────────────────────
# СТРУКТУРЫ ДАННЫХ
# ──────────────────────────────────────────────

@dataclass
class FuturesPrice:
    symbol: str
    mark_price: float
    index_price: float
    funding_rate: float
    next_funding_time: int
    ts: float = field(default_factory=time.time)


@dataclass
class DexPrice:
    symbol: str
    chain: str
    dex_name: str
    price_usd: float
    liquidity_usd: float
    volume_24h: float
    pair_address: str
    ts: float = field(default_factory=time.time)


@dataclass
class SpreadEvent:
    symbol: str
    futures_price: float
    dex_price: float
    spread_pct: float          # положительный = futures дороже DEX
    chain: str
    dex_name: str
    funding_rate: float
    liquidity_usd: float
    ts: float
    close_futures_price: Optional[float] = None
    close_dex_price: Optional[float] = None
    close_spread_pct: Optional[float] = None
    close_ts: Optional[float] = None
    direction_correct: Optional[int] = None  # 1=цена пошла к DEX, -1=к Futures, 0=неясно


# ──────────────────────────────────────────────
# БАЗА ДАННЫХ
# ──────────────────────────────────────────────

async def init_db(db: aiosqlite.Connection):
    await db.execute("""
        CREATE TABLE IF NOT EXISTS spreads (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            symbol          TEXT NOT NULL,
            futures_price   REAL NOT NULL,
            dex_price       REAL NOT NULL,
            spread_pct      REAL NOT NULL,
            chain           TEXT NOT NULL,
            dex_name        TEXT NOT NULL,
            funding_rate    REAL NOT NULL,
            liquidity_usd   REAL NOT NULL,
            ts              REAL NOT NULL,
            close_futures   REAL,
            close_dex       REAL,
            close_spread    REAL,
            close_ts        REAL,
            direction       INTEGER,
            created_at      TEXT DEFAULT (datetime('now'))
        )
    """)
    await db.execute("""
        CREATE INDEX IF NOT EXISTS idx_symbol ON spreads(symbol)
    """)
    await db.execute("""
        CREATE INDEX IF NOT EXISTS idx_ts ON spreads(ts)
    """)
    await db.commit()
    log.info("БД инициализирована: %s", DB_PATH)


async def save_spread(db: aiosqlite.Connection, ev: SpreadEvent) -> int:
    cursor = await db.execute("""
        INSERT INTO spreads
            (symbol, futures_price, dex_price, spread_pct, chain, dex_name,
             funding_rate, liquidity_usd, ts)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (
        ev.symbol, ev.futures_price, ev.dex_price, ev.spread_pct,
        ev.chain, ev.dex_name, ev.funding_rate, ev.liquidity_usd, ev.ts,
    ))
    await db.commit()
    return cursor.lastrowid


async def update_spread_close(db: aiosqlite.Connection, row_id: int, ev: SpreadEvent):
    await db.execute("""
        UPDATE spreads
        SET close_futures = ?, close_dex = ?, close_spread = ?,
            close_ts = ?, direction = ?
        WHERE id = ?
    """, (
        ev.close_futures_price, ev.close_dex_price, ev.close_spread_pct,
        ev.close_ts, ev.direction_correct, row_id,
    ))
    await db.commit()


# ──────────────────────────────────────────────
# DEXSCREENER API
# ──────────────────────────────────────────────

class DexScreener:
    BASE = "https://api.dexscreener.com/latest/dex"
    SEARCH = "https://api.dexscreener.com/latest/dex/search?q={token}"

    def __init__(self, session: aiohttp.ClientSession):
        self.session = session
        self._cache: dict[str, tuple[DexPrice, float]] = {}
        self._cache_ttl = 3.0  # секунды

    async def get_price(self, base_token: str, futures_price: float) -> Optional[DexPrice]:
        """
        Получить лучшую цену токена на DEX по тикеру.

        Защита от коллизий тикеров (мемкоины с тем же названием):
        - Точное совпадение базового тикера
        - Цена DEX не должна отличаться от futures более чем в MAX_PRICE_RATIO раз
        - Минимальная ликвидность пула
        - Минимальный объём торгов за 24h (исключает "мёртвые" пулы)
        """
        now = time.time()
        cached = self._cache.get(base_token)
        if cached and (now - cached[1]) < self._cache_ttl:
            # Дополнительно перепроверяем актуальность кэша по цене
            cached_price, cached_ts = cached
            if futures_price > 0 and cached_price.price_usd > 0:
                ratio = max(futures_price, cached_price.price_usd) / min(futures_price, cached_price.price_usd)
                if ratio > MAX_PRICE_RATIO:
                    # Кэш устарел или это коллизия — сбрасываем
                    del self._cache[base_token]
                else:
                    return cached_price
            else:
                return cached_price

        url = self.SEARCH.format(token=base_token)
        try:
            async with self.session.get(url, timeout=aiohttp.ClientTimeout(total=5)) as r:
                if r.status != 200:
                    return None
                data = await r.json()
        except Exception as e:
            log.debug("DexScreener error [%s]: %s", base_token, e)
            return None

        pairs = data.get("pairs") or []

        candidates = []
        for p in pairs:
            # 1. Только нужные сети
            if p.get("chainId") not in DEX_CHAINS:
                continue
            # 2. Точное совпадение тикера базового токена (защита от коллизий)
            base_sym = p.get("baseToken", {}).get("symbol", "").upper()
            if base_sym != base_token.upper():
                continue
            # 3. Quote токен должен быть стейблом
            quote_sym = p.get("quoteToken", {}).get("symbol", "").upper()
            if quote_sym not in ("USDT", "USDC", "BUSD", "DAI", "USD"):
                continue
            # 4. Минимальная ликвидность
            liq = float(p.get("liquidity", {}).get("usd", 0) or 0)
            if liq < MIN_DEX_LIQUIDITY_USD:
                continue
            # 5. Минимальный объём за 24h (исключаем мёртвые пулы)
            vol24 = float(p.get("volume", {}).get("h24", 0) or 0)
            if vol24 < MIN_DEX_VOLUME_24H_USD:
                continue
            # 6. Цена не должна сильно отличаться от futures (коллизия тикера)
            price_usd = float(p.get("priceUsd") or 0)
            if price_usd <= 0:
                continue
            if futures_price > 0:
                ratio = max(futures_price, price_usd) / min(futures_price, price_usd)
                if ratio > MAX_PRICE_RATIO:
                    log.debug(
                        "КОЛЛИЗИЯ ТИКЕРА пропущена: %s | futures=%.8f dex=%.8f ratio=%.1fx | %s/%s",
                        base_token, futures_price, price_usd, ratio,
                        p.get("chainId"), p.get("dexId"),
                    )
                    continue

            candidates.append(p)

        if not candidates:
            return None

        # Берём самый ликвидный из прошедших фильтр
        best = max(candidates, key=lambda p: float(p.get("liquidity", {}).get("usd", 0) or 0))
        price_usd = float(best.get("priceUsd") or 0)

        result = DexPrice(
            symbol=base_token,
            chain=best["chainId"],
            dex_name=best.get("dexId", "unknown"),
            price_usd=price_usd,
            liquidity_usd=float(best.get("liquidity", {}).get("usd", 0) or 0),
            volume_24h=float(best.get("volume", {}).get("h24", 0) or 0),
            pair_address=best.get("pairAddress", ""),
        )
        self._cache[base_token] = (result, now)
        return result


# ──────────────────────────────────────────────
# BINANCE FUTURES
# ──────────────────────────────────────────────

async def fetch_binance_volumes(session: aiohttp.ClientSession) -> dict[str, float]:
    """Получить 24h объёмы всех USDM фьючерсов для фильтрации."""
    url = "https://fapi.binance.com/fapi/v1/ticker/24hr"
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as r:
            data = await r.json()
        return {
            item["symbol"]: float(item.get("quoteVolume", 0))
            for item in data
            if item["symbol"].endswith("USDT")
        }
    except Exception as e:
        log.error("Ошибка получения объёмов Binance: %s", e)
        return {}


# ──────────────────────────────────────────────
# ГЛАВНЫЙ КЛАСС СКАНЕРА
# ──────────────────────────────────────────────

class SpreadScanner:
    def __init__(self):
        self.futures_prices: dict[str, FuturesPrice] = {}
        self.active_symbols: set[str] = set()     # отфильтрованные символы
        self.volumes: dict[str, float] = {}
        self.db: Optional[aiosqlite.Connection] = None
        self.dex: Optional[DexScreener] = None
        self.session: Optional[aiohttp.ClientSession] = None
        self._running = True
        self._pending_close: list[tuple[int, SpreadEvent, float]] = []  # (row_id, ev, check_at)
        self._stats = {"scanned": 0, "spreads_found": 0, "requests": 0}

    # ── Фильтрация символов ──────────────────

    def update_active_symbols(self):
        """Обновить список активных символов по объёму."""
        before = len(self.active_symbols)
        self.active_symbols = {
            sym for sym, vol in self.volumes.items()
            if MIN_VOLUME_USD <= vol <= MAX_VOLUME_USD
            and sym not in EXCLUDE_SYMBOLS
            and not any(s in sym for s in ["UP", "DOWN", "BULL", "BEAR"])
        }
        log.info(
            "Активных символов: %d → %d (объём $%.0fM–$%.0fM)",
            before, len(self.active_symbols),
            MIN_VOLUME_USD / 1e6, MAX_VOLUME_USD / 1e6,
        )

    # ── Binance WebSocket ────────────────────

    async def binance_ws_loop(self):
        url = "wss://fstream.binance.com/market/stream?streams=!markPrice@arr@1s"
        reconnect_delay = 5
        while self._running:
            try:
                async with websockets.connect(
                    url,
                    ping_interval=20,
                    ping_timeout=10,
                    close_timeout=5,
                ) as ws:
                    log.info("Binance WS подключён")
                    reconnect_delay = 5
                    async for raw in ws:
                        if not self._running:
                            break
                        try:
                            msg = json.loads(raw)
                            items = msg.get("data", [])
                            for item in items:
                                sym = item.get("s", "")
                                if not sym.endswith("USDT"):
                                    continue
                                self.futures_prices[sym] = FuturesPrice(
                                    symbol=sym,
                                    mark_price=float(item.get("p", 0)),
                                    index_price=float(item.get("i", 0)),
                                    funding_rate=float(item.get("r", 0)),
                                    next_funding_time=int(item.get("T", 0)),
                                )
                        except Exception as e:
                            log.debug("WS parse error: %s", e)
                    log.warning("Binance WS соединение закрыто. Реконнект через %ds", reconnect_delay)
                    await asyncio.sleep(reconnect_delay)
            except Exception as e:
                if self._running:
                    log.warning("Binance WS разрыв: %s. Реконнект через %ds", e, reconnect_delay)
                    await asyncio.sleep(reconnect_delay)
                    reconnect_delay = min(reconnect_delay * 2, 60)

    # ── Volume refresh ───────────────────────

    async def volume_refresh_loop(self):
        """Обновлять объёмы каждые 5 минут."""
        while self._running:
            self.volumes = await fetch_binance_volumes(self.session)
            self.update_active_symbols()
            await asyncio.sleep(300)

    # ── DEX polling ─────────────────────────

    async def dex_poll_loop(self):
        """Поллинг DEX цен и расчёт спредов."""
        symbols = list(self.active_symbols)
        idx = 0

        while self._running:
            if not symbols or not self.futures_prices:
                await asyncio.sleep(1)
                symbols = list(self.active_symbols)
                idx = 0
                continue

            # Берём следующий символ по кругу
            if idx >= len(symbols):
                idx = 0
                symbols = list(self.active_symbols)

            sym = symbols[idx]
            idx += 1
            self._stats["scanned"] += 1

            futures = self.futures_prices.get(sym)
            if not futures or futures.mark_price <= 0:
                await asyncio.sleep(POLL_INTERVAL_SEC / max(len(symbols), 1))
                continue

            # Базовый тикер: убираем USDT
            base = sym.replace("USDT", "")
            self._stats["requests"] += 1
            dex = await self.dex.get_price(base, futures.mark_price)

            if dex and dex.price_usd > 0:
                spread = (futures.mark_price - dex.price_usd) / dex.price_usd

                if abs(spread) >= SPREAD_THRESHOLD:
                    ev = SpreadEvent(
                        symbol=sym,
                        futures_price=futures.mark_price,
                        dex_price=dex.price_usd,
                        spread_pct=spread,
                        chain=dex.chain,
                        dex_name=dex.dex_name,
                        funding_rate=futures.funding_rate,
                        liquidity_usd=dex.liquidity_usd,
                        ts=time.time(),
                    )
                    await self._on_spread(ev)

            # Адаптивный интервал — равномерно распределяем запросы
            sleep = POLL_INTERVAL_SEC / max(len(symbols), 1)
            await asyncio.sleep(max(sleep, 0.1))

    # ── Обработка спреда ────────────────────

    async def _on_spread(self, ev: SpreadEvent):
        direction = "▲ FUTURES > DEX" if ev.spread_pct > 0 else "▼ DEX > FUTURES"
        log.info(
            "СПРЕД %s | %s | F=%.6f D=%.6f | %.2f%% | %s/%s | liq=$%.0f | fund=%.4f%%",
            ev.symbol, direction,
            ev.futures_price, ev.dex_price,
            ev.spread_pct * 100,
            ev.chain, ev.dex_name,
            ev.liquidity_usd,
            ev.funding_rate * 100,
        )
        self._stats["spreads_found"] += 1
        row_id = await save_spread(self.db, ev)
        # Запланировать проверку закрытия через CLOSE_CHECK_DELAY_SEC
        self._pending_close.append((row_id, ev, time.time() + CLOSE_CHECK_DELAY_SEC))

    # ── Проверка закрытия спреда ─────────────

    async def close_checker_loop(self):
        """Проверять как закрылся спред через N секунд."""
        while self._running:
            now = time.time()
            ready = [(rid, ev, t) for rid, ev, t in self._pending_close if now >= t]
            self._pending_close = [(rid, ev, t) for rid, ev, t in self._pending_close if now < t]

            for row_id, orig_ev, _ in ready:
                futures = self.futures_prices.get(orig_ev.symbol)
                base = orig_ev.symbol.replace("USDT", "")
                dex = await self.dex.get_price(base, futures.mark_price)

                if not futures or not dex:
                    continue

                close_spread = (futures.mark_price - dex.price_usd) / dex.price_usd

                # Определяем направление движения
                # Если спред был положительным (futures > dex):
                #   цена пошла к DEX = futures упала = спред уменьшился → direction=1 (DEX победил)
                #   цена пошла к Futures = dex поднялся = спред уменьшился → direction=-1 (Futures победил)
                # Упрощённо: смотрим что изменилось больше
                futures_change = (futures.mark_price - orig_ev.futures_price) / orig_ev.futures_price
                dex_change = (dex.price_usd - orig_ev.dex_price) / orig_ev.dex_price

                if orig_ev.spread_pct > 0:
                    # futures был дороже DEX
                    if futures_change < dex_change:
                        direction = 1   # futures упал → цена тянулась к DEX
                    else:
                        direction = -1  # dex вырос → цена тянулась к Futures
                else:
                    # dex был дороже futures
                    if dex_change < futures_change:
                        direction = 1   # dex упал → цена тянулась к Futures
                    else:
                        direction = -1  # futures вырос → цена тянулась к DEX

                orig_ev.close_futures_price = futures.mark_price
                orig_ev.close_dex_price = dex.price_usd
                orig_ev.close_spread_pct = close_spread
                orig_ev.close_ts = now
                orig_ev.direction_correct = direction

                await update_spread_close(self.db, row_id, orig_ev)

                dir_label = "→ DEX" if direction == 1 else "→ FUTURES"
                log.info(
                    "ЗАКРЫТИЕ #%d %s | спред %.2f%% → %.2f%% | направление %s",
                    row_id, orig_ev.symbol,
                    orig_ev.spread_pct * 100, close_spread * 100, dir_label,
                )

            await asyncio.sleep(5)

    # ── Статистика ───────────────────────────

    async def stats_loop(self):
        """Выводить статистику каждые 60 секунд."""
        while self._running:
            await asyncio.sleep(60)
            log.info(
                "СТАТ | активных пар: %d | запросов: %d | спредов: %d | ожидают закрытия: %d",
                len(self.active_symbols),
                self._stats["requests"],
                self._stats["spreads_found"],
                len(self._pending_close),
            )

    # ── Запуск ───────────────────────────────

    async def run(self):
        log.info("Запуск DEX/CEX Spread Scanner")
        log.info("Порог спреда: %.1f%%", SPREAD_THRESHOLD * 100)

        self.db = await aiosqlite.connect(DB_PATH)
        await init_db(self.db)

        connector = aiohttp.TCPConnector(limit=20, ssl=False)
        self.session = aiohttp.ClientSession(connector=connector)
        self.dex = DexScreener(self.session)

        # Первоначальная загрузка объёмов
        log.info("Загружаем объёмы Binance Futures...")
        self.volumes = await fetch_binance_volumes(self.session)
        self.update_active_symbols()

        if not self.active_symbols:
            log.error("Нет активных символов! Проверь настройки фильтра объёма.")
            return

        log.info("Стартуем с %d символами", len(self.active_symbols))

        # Запускаем все корутины
        tasks = [
            asyncio.create_task(self.binance_ws_loop(),   name="binance_ws"),
            asyncio.create_task(self.dex_poll_loop(),     name="dex_poll"),
            asyncio.create_task(self.volume_refresh_loop(), name="vol_refresh"),
            asyncio.create_task(self.close_checker_loop(), name="close_check"),
            asyncio.create_task(self.stats_loop(),         name="stats"),
        ]

        try:
            await asyncio.gather(*tasks)
        except asyncio.CancelledError:
            pass
        finally:
            self._running = False
            for t in tasks:
                t.cancel()
            await self.session.close()
            await self.db.close()
            log.info("Сканер остановлен")


# ──────────────────────────────────────────────
# ТОЧКА ВХОДА
# ──────────────────────────────────────────────

async def main():
    scanner = SpreadScanner()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, lambda: asyncio.create_task(shutdown(scanner)))

    await scanner.run()


async def shutdown(scanner: SpreadScanner):
    log.info("Получен сигнал остановки...")
    scanner._running = False


if __name__ == "__main__":
    asyncio.run(main())
