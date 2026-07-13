"""
market_scanner.py
==================
Двухуровневая архитектура сканирования DEX/CEX спредов.

УРОВЕНЬ 1 (этот файл):
  - Сканирует весь рынок (~400 пар) через DexScreener каждые 30 сек
  - Автоматически обнаруживает пары со спредом > порога
  - Определяет версию пула (V2/V3), адрес, decimals
  - Поддерживает "горячий список" активных пар
  - Передаёт горячие пары в FastDexScanner (Уровень 2)

УРОВЕНЬ 2 (fast_dex_scanner.py):
  - Читает on-chain цены только горячих пар каждую секунду
  - V2: getReserves() — задержка ~1 блок
  - V3: slot0() + sqrtPriceX96 формула
  - Открывает/закрывает позиции через PositionManager → gRPC → Rust

Запуск:
  pip install web3 aiohttp websockets aiosqlite
  python market_scanner.py          # сканирование без торговли
  TRADING=1 python market_scanner.py  # с торговлей

Требования:
  - Рядом должны лежать: fast_dex_scanner.py, position_manager.py,
    rust_exec_shadow_client.py
"""

import asyncio
import aiohttp
import websockets
import json
import time
import logging
import os
import signal
import sys
import collections
import math
from dataclasses import dataclass, field
from typing import Optional

# ──────────────────────────────────────────────────────────────
# НАСТРОЙКИ
# ──────────────────────────────────────────────────────────────

TRADING_ENABLED = os.getenv("TRADING", "0") == "1"

# Пороги для горячего списка
SPREAD_DETECT_PCT   = float(os.getenv("DEX_SPREAD_ENTRY", "0.005"))
SPREAD_MAX_PCT      = 0.05    # 5% — верхний порог спреда
SPREAD_ENTRY_PCT    = float(os.getenv("DEX_SPREAD_ENTRY", "0.005"))
SPREAD_REMOVE_PCT   = float(os.getenv("DEX_SPREAD_CLOSE", "0.003"))
HOT_CONFIRM_COUNT   = 2       # сколько раз подряд должен быть спред для добавления
HOT_REMOVE_MINUTES  = 10      # убрать из горячего списка если нет спреда N минут
MAX_PRICE_RATIO     = 2.0     # Максимальная разница цен (коллизия тикеров)

SOLANA_BLACKLIST = {
    # Токены у которых есть Solana-версии с теми же тикерами
    # но это разные активы — спред никогда не сойдётся
    "XLMUSDT","XMRUSDT","KASUSDT","XAUTUSDT","CCUSDT",
    "LTCUSDT","BCHUSDT","ETCUSDT","DASHUSDT","ZECUSDT",
    "BSVUSDT","PAXGUSDT","LDOUSDT","FETUSDT","ENAUSDT",
    "AXSUSDT","CFXUSDT","CHZUSDT","ATOMUSDT","ICPUSDT",
    "TRXUSDT","HBARUSDT","XLMUSDT","ONDOUSDT","TAOUSDT",
    "ORDIUSDT","BILLUSDT","PORTALUSDT","SKYUSDT","IDUSDT",
    "JUPUSDT","RENDERUSDT","INJUSDT","HEIUSDT","ARBUSDT",
    "LINKUSDT","EDGEUSDT","MORPHOUSDT","NIGHTUSDT","KATUSDT",
    "CHIPUSDT","GENIUSUSDT","ARXUSDT","VVVUSDT","DEXEUSDT",
    "WLFIUSDT","MONUSDT","IOTAUSDT","BSVUSDT","SKRUSDT",
    "币安人生USDT",
}

# Фильтры пар
MIN_VOLUME_24H_USD  = 10_000  # $10K минимальный объём за 24h
MIN_LIQUIDITY_USD   = 400_000 # $400K минимальная ликвидность
MAX_VOLUME_24H_USD  = 100_000_000  # $100M — исключаем топ-ликвидность
MIN_FUTURES_VOL_USD = 1_000_000   # $1M на Binance Futures
MAX_SPREAD_PCT      = 0.15    # 15% — максимальный адекватный спред (защита от скам-токенов)

# Сети которые сканируем
# EVM сети — on-chain getReserves()/slot0() через JSON-RPC
# solana — Jupiter Price API V2 (отдельный модуль, без RPC)
SCAN_CHAINS_EVM     = ["bsc", "arbitrum", "base"]
SCAN_CHAINS_SOLANA  = ["solana"]
SCAN_CHAINS         = SCAN_CHAINS_EVM + SCAN_CHAINS_SOLANA

# Исключённые символы
EXCLUDE_SYMBOLS = {
    "BTCUSDT","ETHUSDT","BNBUSDT","SOLUSDT","XRPUSDT",
    "ADAUSDT","DOGEUSDT","AVAXUSDT","DOTUSDT","MATICUSDT",
    "USDCUSDT","BUSDUSDT","TUSDUSDT","CAKEUSDT",
}

# Интервалы
MARKET_SCAN_INTERVAL   = 30    # секунд между полными сканами рынка
BINANCE_VOL_REFRESH    = 300   # обновление объёмов Binance каждые 5 мин
JUPITER_BATCH_INTERVAL = 2.5   # секунд между пакетными запросами Jupiter
                                # (все Solana токены за один запрос)

# ── RPC ноды EVM ────────────────────────────────────────────────────────────
#
# Приоритет нод:
#   1. Ankr бесплатный (https://ankr.com) — регистрация без карты,
#      ~30 req/sec на BSC/ARB/Base, низкий latency.
#      Получи ключ на https://www.ankr.com/rpc/ и вставь в ANKR_KEY ниже.
#   2. PublicNode (https://publicnode.com) — без ключа, ~10 req/sec
#   3. Binance/Arbitrum официальные — резерв, нестабильны
#
# Для продакшена: QuickNode (~$49/мес) даёт 50ms latency из Токио
# ────────────────────────────────────────────────────────────────────────────

ANKR_KEY = os.getenv("ANKR_KEY", "")  # вставь ключ из ankr.com/rpc

def _ankr(network: str) -> str:
    """Сформировать Ankr RPC URL с ключом если есть."""
    base = f"https://rpc.ankr.com/{network}"
    return f"{base}/{ANKR_KEY}" if ANKR_KEY else base

RPC_NODES = {
    "bsc": [
        _ankr("bsc"),                              # Ankr — лучший вариант
        "https://bsc.publicnode.com",              # PublicNode — без ключа
        "https://bsc-dataseed1.binance.org",       # Официальный Binance
        "https://bsc-dataseed2.binance.org",
    ],
    "arbitrum": [
        _ankr("arbitrum"),                         # Ankr
        "https://arbitrum.publicnode.com",         # PublicNode
        "https://arb1.arbitrum.io/rpc",            # Официальный Arbitrum
        "https://arbitrum-one.public.blastapi.io",
    ],
    "base": [
        _ankr("base"),                             # Ankr
        "https://base.publicnode.com",             # PublicNode
        "https://mainnet.base.org",                # Официальный Base
        "https://base-mainnet.public.blastapi.io",
    ],
}

# Сколько нод опрашивать параллельно для race (берём первый ответ)
# 3 = хороший баланс скорости и нагрузки
RPC_RACE_COUNT = int(os.getenv("RPC_RACE_COUNT", "3"))

# Jupiter Price API V2 для Solana
# Один запрос возвращает цены ВСЕХ токенов одновременно
# Задержка ~300–800ms, без явного rate-limit для публичного API
JUPITER_PRICE_URL = "https://api.jup.ag/price/v3"

# Маппинг: symbol → mint адрес токена на Solana
# Заполняется автоматически при обнаружении пар через DexScreener
# Можно добавить вручную для ускорения старта
SOLANA_MINT_CACHE: dict[str, str] = {
    # symbol (без USDT) → mint address
    # Примеры известных токенов:
    "POPCAT":   "7GCihgDB8fe6KNjn2MYtkzZcRjQy3t9GHdC8uHYmW2hr",
    "BONK":     "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263",
    "WIF":      "EKpQGSJtjMFqKZ9KQanSqYXRcF8fBopzLHYxdM65zcjm",
    "TRUMP":    "6p6xgHyF7AeE6TZkSmFsko444wqoP15icUSqi2jfGiPN",
    "MELANIA":  "FUAfBo2jgks6gB4Z4LfZkqSZgzNucisEHqnNebaRxM1P",
    "JUP":      "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN",
    "RENDER":   "rndrizKT3MK1iimdxRdWabcF7Zg7AR5T4nud4EkHBof",
}

# ──────────────────────────────────────────────────────────────
# ABI
# ──────────────────────────────────────────────────────────────

# V2: PancakeSwap V2 / Uniswap V2
ABI_V2 = json.loads("""[
    {"constant":true,"inputs":[],"name":"getReserves",
     "outputs":[
       {"name":"_reserve0","type":"uint112"},
       {"name":"_reserve1","type":"uint112"},
       {"name":"_blockTimestampLast","type":"uint32"}
     ],"type":"function"},
    {"constant":true,"inputs":[],"name":"token0",
     "outputs":[{"name":"","type":"address"}],"type":"function"},
    {"constant":true,"inputs":[],"name":"token1",
     "outputs":[{"name":"","type":"address"}],"type":"function"}
]""")

# V3: Uniswap V3 / PancakeSwap V3
ABI_V3 = json.loads("""[
    {"inputs":[],"name":"slot0",
     "outputs":[
       {"name":"sqrtPriceX96","type":"uint160"},
       {"name":"tick","type":"int24"},
       {"name":"observationIndex","type":"uint16"},
       {"name":"observationCardinality","type":"uint16"},
       {"name":"observationCardinalityNext","type":"uint16"},
       {"name":"feeProtocol","type":"uint8"},
       {"name":"unlocked","type":"bool"}
     ],"stateMutability":"view","type":"function"},
    {"inputs":[],"name":"token0",
     "outputs":[{"name":"","type":"address"}],"stateMutability":"view","type":"function"},
    {"inputs":[],"name":"token1",
     "outputs":[{"name":"","type":"address"}],"stateMutability":"view","type":"function"}
]""")

# ──────────────────────────────────────────────────────────────
# ЛОГИРОВАНИЕ
# ──────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler("market_scanner.log"),
        logging.StreamHandler(sys.stdout),
    ],
)
log = logging.getLogger("market")

# ──────────────────────────────────────────────────────────────
# СТРУКТУРЫ ДАННЫХ
# ──────────────────────────────────────────────────────────────

@dataclass
class PoolInfo:
    """Информация о DEX пуле — заполняется при обнаружении."""
    symbol:         str
    chain:          str
    pool_address:   str           # для Solana = mint адрес токена
    dex_id:         str
    version:        str           # "V2", "V3", "JUPITER"
    token_index:    int           # 0 = token0, 1 = token1 (только EVM)
    token_decimals: int
    quote_decimals: int
    liquidity_usd:  float
    volume_24h:     float
    dex_price:      float         # последняя известная цена
    last_updated:   float = field(default_factory=time.time)


@dataclass
class HotPair:
    """Пара в горячем списке — активно мониторится on-chain / Jupiter."""
    pool:           PoolInfo
    confirm_count:  int   = 0
    confirmed:      bool  = False
    last_spread_ts: float = field(default_factory=time.time)
    last_spread:    float = 0.0
    baseline_spread:float = 0.0


# ──────────────────────────────────────────────────────────────
# ГЛОБАЛЬНОЕ СОСТОЯНИЕ
# ──────────────────────────────────────────────────────────────

futures_prices: dict[str, float] = {}       # symbol → markPrice
futures_volumes: dict[str, float] = {}      # symbol → 24h volume USD
hot_pairs: dict[str, HotPair] = {}          # symbol → HotPair
baseline_spreads: dict[str, float] = {}     # symbol -> ema_spread
last_spread_times: dict[str, float] = {}    # symbol -> timestamp
candidate_counts: dict[str, int] = {}       # symbol → счётчик подтверждений
funding_rates: dict[str, float] = {}        # symbol → funding rate
price_history: dict[str, collections.deque] = {}         # symbol → [(ts, price), ...]
dex_price_history: dict[str, collections.deque] = {}     # symbol -> [(ts, dex_price), ...]


# ──────────────────────────────────────────────────────────────
# ON-CHAIN ЦЕНЫ
# ──────────────────────────────────────────────────────────────

async def get_onchain_price(pool: PoolInfo, session: aiohttp.ClientSession) -> Optional[float]:
    """
    Получить актуальную цену из пула.

    EVM (BSC / Arbitrum / Base):
      V2: getReserves() → reserve1/reserve0 с учётом decimals
      V3: slot0() → sqrtPriceX96 → цена

    Solana:
      Цена уже получена пакетным запросом Jupiter и хранится в pool.dex_price.
      Эта функция просто возвращает кэшированное значение.
      Реальное обновление происходит в solana_jupiter_loop().
    """
    if pool.chain == "solana":
        # Jupiter обновляет цену в отдельном цикле
        # Возвращаем None если данные старше 5 секунд
        if time.time() - pool.last_updated > 5.0:
            return None
        return pool.dex_price if pool.dex_price > 0 else None

    nodes = RPC_NODES.get(pool.chain, [])
    if not nodes:
        return None

    if pool.version == "V2":
        return await _get_price_v2(pool, nodes, session)
    elif pool.version == "V3":
        return await _get_price_v3(pool, nodes, session)
    return None


async def _eth_call(session: aiohttp.ClientSession, nodes: list,
                    to: str, data: str) -> Optional[str]:
    """
    JSON-RPC eth_call — параллельный race по нескольким нодам.

    Отправляем запрос в RPC_RACE_COUNT нод одновременно,
    берём первый успешный ответ, отменяем остальные.
    Это снижает задержку с ~800ms до ~150-300ms на публичных нодах.

    Fallback: если все параллельные ноды не ответили — пробуем остаток
    последовательно (чтобы не потерять данные при rate-limit одной ноды).
    """
    payload = {
        "jsonrpc": "2.0", "id": 1,
        "method": "eth_call",
        "params": [{"to": to, "data": data}, "latest"],
    }

    race_nodes  = nodes[:RPC_RACE_COUNT]
    spare_nodes = nodes[RPC_RACE_COUNT:]

    async def _single_call(node: str) -> Optional[str]:
        """Один RPC вызов — возвращает результат или None."""
        try:
            async with session.post(
                node, json=payload,
                timeout=aiohttp.ClientTimeout(total=3),
                headers={"Content-Type": "application/json"},
            ) as r:
                if r.status == 429:
                    log.debug("RPC rate-limit [%s]", node)
                    return None
                if r.status != 200:
                    return None
                res    = await r.json()
                result = res.get("result")
                if result and result not in ("0x", "0x0", None, ""):
                    return result
                return None
        except asyncio.TimeoutError:
            return None
        except Exception as e:
            log.debug("RPC ошибка [%s]: %s", node, e)
            return None

    # ── Race: параллельно опрашиваем первые RPC_RACE_COUNT нод ──
    tasks = [asyncio.create_task(_single_call(n)) for n in race_nodes]
    result = None
    pending = set(tasks)

    while pending and result is None:
        done, pending = await asyncio.wait(
            pending, return_when=asyncio.FIRST_COMPLETED
        )
        for t in done:
            val = t.result()
            if val is not None:
                result = val
                break

    # Отменяем незавершённые задачи
    for t in pending:
        t.cancel()
    # Даём время на отмену
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)

    if result:
        return result

    # ── Fallback: запасные ноды последовательно ──────────────────
    for node in spare_nodes:
        val = await _single_call(node)
        if val is not None:
            return val

    return None


async def _get_price_v2(pool: PoolInfo, nodes: list,
                         session: aiohttp.ClientSession) -> Optional[float]:
    """
    V2: getReserves() → price = reserve_quote / reserve_token
    selector: 0x0902f1ac
    """
    result = await _eth_call(session, nodes, pool.pool_address, "0x0902f1ac")
    if not result or len(result) < 130:
        return None

    raw = result[2:]  # убираем '0x'
    r0 = int(raw[0:64],   16)
    r1 = int(raw[64:128], 16)

    if r0 == 0 or r1 == 0:
        return None

    # Нормализуем с учётом decimals
    r0_norm = r0 / (10 ** pool.token_decimals)
    r1_norm = r1 / (10 ** pool.quote_decimals)

    if pool.token_index == 0:
        # token0 = целевой токен, token1 = стейбл
        price = r1_norm / r0_norm
    else:
        # token0 = стейбл, token1 = целевой токен
        price = r0_norm / r1_norm

    return price


async def _get_price_v3(pool: PoolInfo, nodes: list,
                         session: aiohttp.ClientSession) -> Optional[float]:
    """
    V3: slot0() → sqrtPriceX96 → price
    selector: 0x3850c7bd

    Формула:
      price = (sqrtPriceX96 / 2^96)^2 * (10^token_decimals / 10^quote_decimals)
    """
    result = await _eth_call(session, nodes, pool.pool_address, "0x3850c7bd")
    if not result or len(result) < 66:
        return None

    raw = result[2:]
    sqrt_price_x96 = int(raw[0:64], 16)

    if sqrt_price_x96 == 0:
        return None

    # Базовая цена (без учёта token_index и decimals)
    price_raw = (sqrt_price_x96 / (2 ** 96)) ** 2

    # Корректировка на decimals
    decimal_adj = (10 ** pool.token_decimals) / (10 ** pool.quote_decimals)

    if pool.token_index == 0:
        price = price_raw * decimal_adj
    else:
        price = (1 / price_raw) * decimal_adj if price_raw > 0 else None

    return price


# ──────────────────────────────────────────────────────────────
# ОПРЕДЕЛЕНИЕ ВЕРСИИ ПУЛА И DECIMALS
# ──────────────────────────────────────────────────────────────

def detect_pool_version(dex_id: str, chain: str) -> str:
    """
    Определить версию пула по dexId из DexScreener.

    Base:     Aerodrome V2 = форк Velodrome = форк Uniswap V2 → getReserves()
              Aerodrome V3 = CL (Concentrated Liquidity) → slot0()
    BSC:      PancakeSwap без версии = V2
    Arbitrum: Uniswap без версии = V3
    Solana:   всегда JUPITER
    """
    if chain == "solana":
        return "JUPITER"

    d = dex_id.lower()

    if "v3" in d or "cl" in d or "concentrated" in d:
        return "V3"
    if "v4" in d:
        return "V4"       # не поддерживаем
    if "v2" in d:
        return "V2"

    # Специфика по DEX и сети
    if "aerodrome" in d:
        return "V2"       # Aerodrome без версии = V2 (совместим с getReserves)
    if "pancakeswap" in d:
        return "V2"       # PancakeSwap без версии = V2
    if "uniswap" in d and chain == "arbitrum":
        return "V3"       # Uniswap на Arbitrum без версии = V3
    if "uniswap" in d and chain == "base":
        return "V3"

    return "V2"           # по умолчанию


def guess_decimals(symbol: str, chain: str) -> tuple[int, int]:
    """
    Угадать decimals токена и quote.

    USDT на BSC и Base = 18 знаков
    USDC на Arbitrum и Base = 6 знаков
    Большинство ERC-20 токенов = 18 знаков
    """
    token_dec = 18   # почти все токены

    # Quote decimals зависят от стейбла в пуле
    if chain == "arbitrum":
        quote_dec = 6    # USDC на Arbitrum = 6
    elif chain == "base":
        quote_dec = 6    # USDC на Base = 6
    else:
        quote_dec = 18   # USDT на BSC = 18

    return token_dec, quote_dec


# ──────────────────────────────────────────────────────────────
# SOLANA — JUPITER PRICE API V2
# ──────────────────────────────────────────────────────────────

async def solana_jupiter_loop(session: aiohttp.ClientSession):
    """
    Пакетный запрос цен ВСЕХ горячих Solana токенов каждые ~1.5 сек.

    Преимущества перед поштучными запросами:
      - Один HTTP запрос вместо N
      - Задержка ~300–800ms (быстрее DexScreener ~15–30 сек)
      - Нет явного rate-limit для публичного Jupiter API

    Обновляет pool.dex_price и pool.last_updated в hot_pairs.
    Функция get_onchain_price() для Solana читает этот кэш.
    """
    log.info("Jupiter Solana loop запущен")
    retry_delay = JUPITER_BATCH_INTERVAL

    while True:
        # Очистка черного списка
        for sym in list(hot_pairs.keys()):
            if sym in SOLANA_BLACKLIST:
                hot_pairs.pop(sym, None)

        # Собираем все горячие Solana пары
        sol_pairs = {
            sym: hp for sym, hp in hot_pairs.items()
            if hp.pool.chain == "solana"
        }

        # Также добавляем токены из SOLANA_MINT_CACHE которые
        # есть в futures_prices но ещё не в hot_pairs
        # (для первичного обнаружения спредов)
        all_mints: dict[str, str] = {}  # mint → symbol
        for base, mint in SOLANA_MINT_CACHE.items():
            sym = base + "USDT"
            if sym in futures_prices:
                all_mints[mint] = sym

        # Добавляем мінты из горячих пар
        for sym, hp in sol_pairs.items():
            mint = hp.pool.pool_address  # для Solana pool_address = mint
            if mint:
                all_mints[mint] = sym

        if not all_mints:
            await asyncio.sleep(retry_delay)
            continue

        mints_str = ",".join(all_mints.keys())
        t0 = time.monotonic()

        try:
            async with session.get(
                JUPITER_PRICE_URL,
                params={"ids": mints_str},
                timeout=aiohttp.ClientTimeout(total=5),
            ) as r:
                if r.status == 429:
                    log.warning("Jupiter rate-limit, ждём 5 сек")
                    await asyncio.sleep(5.0)
                    continue
                if r.status != 200:
                    log.warning("Jupiter HTTP %s", r.status)
                    await asyncio.sleep(retry_delay)
                    continue
                data = await r.json()

            latency_ms = (time.monotonic() - t0) * 1000
            prices_data = data.get("data", data)
            updated = 0
            max_anom = 0.0
            max_anom_sym = ""

            for mint, sym in all_mints.items():
                info = prices_data.get(mint)
                if not info:
                    continue
                # Пропускаем derivedPrice — это синтетические/расчётные цены (wrapped токены),
                # не реальные рыночные цены. Торгуемые арбитражные возможности бывают
                # только при type="price" (реальная ликвидность в пуле).
                price_type = info.get("type", "")
                if price_type == "derivedPrice":
                    log.debug("Jupiter: %s (%s) — derivedPrice, пропускаем", sym, mint)
                    continue
                price = float(info.get("usdPrice") or 0)
                if price <= 0:
                    continue

                now_time = time.time()
                if sym not in dex_price_history:
                    dex_price_history[sym] = collections.deque(maxlen=20)
                dex_price_history[sym].append((now_time, price))

                dex_trend_5s = 0.0
                if len(dex_price_history[sym]) >= 2:
                    cutoff = now_time - 10.0
                    old_p = None
                    for ts, p in dex_price_history[sym]:
                        if ts > cutoff:
                            old_p = p
                            break
                    if old_p and old_p > 0:
                        dex_trend_5s = (price - old_p) / old_p

                # Обновляем горячую пару если она есть
                if sym in hot_pairs:
                    hot_pairs[sym].pool.dex_price   = price
                    hot_pairs[sym].pool.last_updated = time.time()
                    updated += 1

                # Проверяем спред для обнаружения новых горячих пар
                fut_price = futures_prices.get(sym)
                if fut_price and fut_price > 0:
                    spread = (fut_price - price) / price
                    
                    if sym in SOLANA_BLACKLIST:
                        continue
                    if abs(spread) > SPREAD_MAX_PCT:
                        continue

                    # Расчет EMA базового спреда
                    now_ts = time.time()
                    dt = now_ts - last_spread_times.get(sym, now_ts)
                    last_spread_times[sym] = now_ts
                    
                    # Если пара уже стала горячей, замедляем EMA, чтобы не терять аномалию слишком быстро
                    decay_window = 1200.0 if sym in hot_pairs else 300.0
                    alpha = 1 - math.exp(-max(dt, 1) / decay_window)
                    
                    if sym not in baseline_spreads:
                        baseline_spreads[sym] = spread
                    else:
                        baseline_spreads[sym] = alpha * spread + (1 - alpha) * baseline_spreads[sym]
                        
                    anomaly = spread - baseline_spreads[sym]
                        
                    if abs(anomaly) > abs(max_anom):
                        max_anom = anomaly
                        max_anom_sym = sym
                        
                    is_candidate = False
                    
                    # Жесткий фильтр тренда (импульса)
                    # Даже для огромных аномалий нужен хотя бы микро-импульс (0.2%) в нужную сторону
                    MIN_CONFIRM_TREND = 0.002
                    
                    if abs(anomaly) >= SPREAD_DETECT_PCT and abs(anomaly) <= MAX_SPREAD_PCT:
                        if anomaly > 0 and dex_trend_5s <= -MIN_CONFIRM_TREND:
                            is_candidate = True
                        elif anomaly < 0 and dex_trend_5s >= MIN_CONFIRM_TREND:
                            is_candidate = True
                    else:
                        # DEX-Oracle Hybrid Logic
                        SPREAD_DETECT_IMPULSE = 0.0035  # 0.35% minimum spread
                        IMPULSE_MIN = 0.005             # 0.5% impulse on DEX
                        
                        if anomaly >= SPREAD_DETECT_IMPULSE and anomaly <= MAX_SPREAD_PCT:
                            # anomaly > 0 => DEX is cheaper => we want to SHORT Binance => we expect DEX is dumping
                            if dex_trend_5s <= -IMPULSE_MIN:
                                is_candidate = True
                        elif anomaly <= -SPREAD_DETECT_IMPULSE and anomaly >= -MAX_SPREAD_PCT:
                            # anomaly < 0 => DEX is expensive => we want to LONG Binance => we expect DEX is pumping
                            if dex_trend_5s >= IMPULSE_MIN:
                                is_candidate = True

                    if is_candidate and sym not in hot_pairs:
                        # Защита от коллизий — цена не должна отличаться сильно
                        ratio = max(fut_price, price) / min(fut_price, price)
                        if ratio <= MAX_PRICE_RATIO:
                            candidate_counts[sym] = candidate_counts.get(sym, 0) + 1
                            log.info("КАНДИДАТ %s спред=%.2f%% подтв=%d/%d liq=$%.0f",
                                     sym, spread*100, candidate_counts[sym], HOT_CONFIRM_COUNT, 0)
                            if candidate_counts[sym] >= HOT_CONFIRM_COUNT:
                                # Создаём PoolInfo для Solana пары
                                pool = PoolInfo(
                                    symbol=sym,
                                    chain="solana",
                                    pool_address=mint,
                                    dex_id="jupiter",
                                    version="JUPITER",
                                    token_index=0,
                                    token_decimals=9,    # большинство SPL токенов = 9
                                    quote_decimals=6,    # USDC на Solana = 6
                                    liquidity_usd=0,     # Jupiter не даёт ликвидность
                                    volume_24h=0,
                                    dex_price=price,
                                )
                                hot_pairs[sym] = HotPair(
                                    pool=pool,
                                    confirm_count=candidate_counts[sym],
                                    confirmed=True,
                                    last_spread=spread,
                                    baseline_spread=baseline_spreads[sym]
                                )
                                log.info(
                                    "🔥 ГОРЯЧИЙ Solana %s | спред=%.2f%% | "
                                    "F=%.6f D=%.6f | mint=%s",
                                    sym, spread * 100, fut_price, price, mint,
                                )

            if updated > 0:
                log.info("Jupiter: обновлено %d Solana пар за %.0f мс", updated, latency_ms)
            else:
                log.debug("Jupiter: 0 пар обновлено! all_mints=%s", list(all_mints.keys()))

            if max_anom_sym:
                log.info("Jupiter max anomaly: %s (%.6f%%)", max_anom_sym, max_anom * 100)

            retry_delay = JUPITER_BATCH_INTERVAL

        except asyncio.TimeoutError:
            log.debug("Jupiter timeout, повтор")
            retry_delay = min(retry_delay * 2, 10.0)
        except Exception as e:
            log.warning("Jupiter ошибка: %s", e)
            retry_delay = min(retry_delay * 2, 10.0)

        await asyncio.sleep(retry_delay)


# ──────────────────────────────────────────────────────────────

async def scan_market_once(session: aiohttp.ClientSession):
    """
    Один проход по всему рынку:
    1. Берём символы из futures_prices (уже отфильтрованные по объёму)
    2. Для каждого запрашиваем DexScreener
    3. Если спред > порога — обновляем candidate_counts
    4. Если подтверждений достаточно — добавляем в hot_pairs
    """
    symbols_to_scan = [
        sym for sym, vol in futures_volumes.items()
        if MIN_FUTURES_VOL_USD <= vol <= MAX_VOLUME_24H_USD
        and sym not in EXCLUDE_SYMBOLS
        and sym in futures_prices
    ]

    if not symbols_to_scan:
        log.debug("Нет символов для сканирования")
        return

    found_spreads = 0
    new_hot = 0

    for sym in symbols_to_scan:
        fut_price = futures_prices.get(sym)
        if not fut_price:
            continue

        base = sym.replace("USDT", "")
        pool = await _dexscreener_best_pool(session, base, fut_price)

        if not pool:
            await asyncio.sleep(0.2)
            continue

        dex_price = pool.dex_price
        if dex_price <= 0:
            await asyncio.sleep(0.2)
            continue

        spread = (fut_price - dex_price) / dex_price

        if sym in SOLANA_BLACKLIST:
            continue

        if abs(spread) > SPREAD_MAX_PCT:
            log.debug("СПРЕД СЛИШКОМ БОЛЬШОЙ %s: %.1f%% → пропуск (коллизия?)",
                      sym, spread*100)
            continue

        # Расчет EMA базового спреда
        now_ts = time.time()
        dt = now_ts - last_spread_times.get(sym, now_ts)
        last_spread_times[sym] = now_ts
        alpha = 1 - math.exp(-max(dt, 1) / 300.0) # 5m window
        
        if sym not in baseline_spreads:
            baseline_spreads[sym] = spread
        else:
            baseline_spreads[sym] = alpha * spread + (1 - alpha) * baseline_spreads[sym]
            
        anomaly = spread - baseline_spreads[sym]

        if abs(anomaly) >= SPREAD_DETECT_PCT and abs(anomaly) <= MAX_SPREAD_PCT:
            found_spreads += 1
            candidate_counts[sym] = candidate_counts.get(sym, 0) + 1
            log.info("КАНДИДАТ %s спред=%.2f%% подтв=%d/%d liq=$%.0f",
                     sym, spread*100, candidate_counts[sym], HOT_CONFIRM_COUNT,
                     pool.liquidity_usd if pool else 0)

            log.debug(
                "ОБНАРУЖЕН %s | спред=%.2f%% | F=%.6f D=%.6f | подтв=%d | %s/%s",
                sym, spread * 100, fut_price, dex_price,
                candidate_counts[sym], pool.chain, pool.dex_id,
            )

            # Достаточно подтверждений — добавляем в горячий список
            if candidate_counts[sym] >= HOT_CONFIRM_COUNT and sym not in hot_pairs:
                hot_pairs[sym] = HotPair(pool=pool, confirm_count=candidate_counts[sym],
                                         confirmed=True, last_spread=spread, baseline_spread=baseline_spreads[sym])
                new_hot += 1
                log.info(
                    "🔥 ГОРЯЧИЙ %s | спред=%.2f%% | %s/%s | liq=$%.0fK | vol24=$%.0fK",
                    sym, spread * 100, pool.chain, pool.dex_id,
                    pool.liquidity_usd / 1000, pool.volume_24h / 1000,
                )

            elif sym in hot_pairs:
                hot_pairs[sym].last_spread_ts = time.time()
                hot_pairs[sym].last_spread = spread
                hot_pairs[sym].pool = pool  # обновляем данные пула

        else:
            # Спред исчез — сбрасываем счётчик
            if sym in candidate_counts:
                candidate_counts[sym] = max(0, candidate_counts[sym] - 1)

            # Убираем из горячего списка если долго нет спреда
            if sym in hot_pairs:
                age_no_spread = time.time() - hot_pairs[sym].last_spread_ts
                if age_no_spread > HOT_REMOVE_MINUTES * 60:
                    log.info("❄️  УБРАН из горячего %s (нет спреда %.0f мин)",
                             sym, age_no_spread / 60)
                    hot_pairs.pop(sym, None)
                    candidate_counts.pop(sym, None)

        await asyncio.sleep(0.25)  # ~4 req/sec — безопасно для DexScreener

    if found_spreads or new_hot:
        log.info(
            "Скан завершён | проверено: %d | спредов: %d | горячих: %d (+%d новых)",
            len(symbols_to_scan), found_spreads, len(hot_pairs), new_hot,
        )


async def _geckoterminal_best_pool(session: aiohttp.ClientSession,
                                   base_token: str,
                                   futures_price: float) -> Optional[PoolInfo]:
    """
    Резервный источник discovery — GeckoTerminal REST API.

    Используется когда DexScreener вернул 429 или пустой результат.
    Demo план: бесплатно, без карты, 10,000 req/мес (~333/день).
    Endpoint: https://api.geckoterminal.com/api/v2/search/pools?query=TOKEN

    Ограничения: 30 req/min на публичном плане без ключа.
    """
    # GeckoTerminal network IDs отличаются от DexScreener
    GT_CHAIN_MAP = {
        "bsc":       "bsc",
        "arbitrum":  "arbitrum",
        "base":      "base",
        "solana":    "solana",
    }

    url = f"https://api.geckoterminal.com/api/v2/search/pools"
    try:
        async with session.get(
            url,
            params={"query": base_token, "network": ",".join(SCAN_CHAINS_EVM)},
            timeout=aiohttp.ClientTimeout(total=6),
            headers={"Accept": "application/json;version=20230302"},
        ) as r:
            if r.status == 429:
                log.debug("GeckoTerminal rate-limit для %s", base_token)
                return None
            if r.status != 200:
                return None
            data = await r.json()
    except Exception as e:
        log.debug("GeckoTerminal ошибка [%s]: %s", base_token, e)
        return None

    pools = (data.get("data") or [])
    best  = None
    best_liq = 0

    for p in pools:
        attrs = p.get("attributes", {})
        rels  = p.get("relationships", {})

        # Сеть
        network_data = rels.get("network", {}).get("data", {})
        chain = network_data.get("id", "")
        if chain not in SCAN_CHAINS_EVM:
            continue

        # Тикер базового токена
        base_sym = attrs.get("base_token_symbol", "").upper()
        if base_sym != base_token.upper():
            continue

        # Quote = стейбл
        quote_sym = attrs.get("quote_token_symbol", "").upper()
        if quote_sym not in ("USDT", "USDC", "BUSD", "DAI", "USDE"):
            continue

        price = float(attrs.get("base_token_price_usd") or 0)
        liq   = float(attrs.get("reserve_in_usd") or 0)
        vol   = float((attrs.get("volume_usd") or {}).get("h24") or 0)

        if price <= 0 or liq < MIN_LIQUIDITY_USD or vol < MIN_VOLUME_24H_USD:
            continue

        # Защита от коллизий
        if futures_price > 0:
            ratio = max(futures_price, price) / min(futures_price, price)
            if ratio > 5.0:
                continue

        if liq > best_liq:
            best_liq  = liq
            pool_addr = attrs.get("address", "")
            dex_data  = rels.get("dex", {}).get("data", {})
            dex_id    = dex_data.get("id", "unknown")
            version   = detect_pool_version(dex_id, chain)

            if version == "V4":
                continue

            tok_dec, quo_dec = guess_decimals(base_token, chain)
            best = PoolInfo(
                symbol=base_token + "USDT",
                chain=chain,
                pool_address=pool_addr,
                dex_id=dex_id,
                version=version,
                token_index=0,
                token_decimals=tok_dec,
                quote_decimals=quo_dec,
                liquidity_usd=liq,
                volume_24h=vol,
                dex_price=price,
            )

    return best


async def _dexscreener_best_pool(session: aiohttp.ClientSession,
                                  base_token: str,
                                  futures_price: float) -> Optional[PoolInfo]:
    """
    Найти лучший пул через DexScreener.
    Поддерживает BSC, Arbitrum, Base (EVM) и Solana.

    Для Solana: pool_address = mint адрес токена (для Jupiter API).
    Для EVM:    pool_address = адрес пула контракта.
    """
    url = f"https://api.dexscreener.com/latest/dex/search?q={base_token}"
    dex_result = None
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=5)) as r:
            if r.status == 429:
                log.debug("DexScreener rate-limit [%s] → GeckoTerminal fallback",
                          base_token)
                return await _geckoterminal_best_pool(session, base_token,
                                                      futures_price)
            if r.status != 200:
                return await _geckoterminal_best_pool(session, base_token,
                                                      futures_price)
            dex_result = await r.json()
    except Exception as e:
        log.debug("DexScreener ошибка [%s]: %s → GT fallback", base_token, e)
        return await _geckoterminal_best_pool(session, base_token, futures_price)

    pairs = dex_result.get("pairs") or [] if dex_result else []
    best = None
    best_liq = 0

    for p in pairs:
        chain = p.get("chainId", "")
        if chain not in SCAN_CHAINS:
            continue

        # Точное совпадение тикера
        base_sym = p.get("baseToken", {}).get("symbol", "").upper()
        if base_sym != base_token.upper():
            continue

        # Quote = стейбл
        quote_sym = p.get("quoteToken", {}).get("symbol", "").upper()
        if quote_sym not in ("USDT", "USDC", "BUSD", "DAI", "USDE"):
            continue

        liq   = float(p.get("liquidity", {}).get("usd", 0) or 0)
        vol   = float(p.get("volume",    {}).get("h24", 0) or 0)
        price = float(p.get("priceUsd") or 0)

        if price <= 0:
            continue

        # Защита от коллизий тикеров
        if futures_price > 0:
            ratio = max(futures_price, price) / min(futures_price, price)
            if ratio > 5.0:
                log.debug("Коллизия тикера %s: fut=%.6f dex=%.6f ratio=%.1fx",
                          base_token, futures_price, price, ratio)
                continue

        # Для Solana — менее строгий фильтр ликвидности
        # (Jupiter API агрегирует несколько пулов, лик может быть занижена)
        if chain == "solana":
            if vol < MIN_VOLUME_24H_USD:
                continue
        else:
            if liq < MIN_LIQUIDITY_USD:
                continue
            if vol < MIN_VOLUME_24H_USD:
                continue

        if liq > best_liq or (chain == "solana" and best is None):
            best_liq = liq
            dex_id  = p.get("dexId", "unknown")
            version = detect_pool_version(dex_id, chain)

            # V4 не поддерживаем
            if version == "V4":
                continue

            tok_dec, quo_dec = guess_decimals(base_token, chain)

            # Для Solana: pool_address = mint адрес базового токена
            if chain == "solana":
                pool_addr = p.get("baseToken", {}).get("address", "")
                # Сохраняем mint в кэш для Jupiter
                if pool_addr:
                    SOLANA_MINT_CACHE[base_token] = pool_addr
            else:
                pool_addr = p.get("pairAddress", "")

            best = PoolInfo(
                symbol=base_token + "USDT",
                chain=chain,
                pool_address=pool_addr,
                dex_id=dex_id,
                version=version,
                token_index=0,      # уточнить по BscScan для EVM пулов
                token_decimals=tok_dec,
                quote_decimals=quo_dec,
                liquidity_usd=liq,
                volume_24h=vol,
                dex_price=price,
            )

    # Если DexScreener ничего не нашёл — пробуем GeckoTerminal
    if best is None:
        log.debug("DexScreener пустой [%s] → GeckoTerminal fallback", base_token)
        best = await _geckoterminal_best_pool(session, base_token, futures_price)

    return best


# ──────────────────────────────────────────────────────────────
# LEVEL 2: ON-CHAIN МОНИТОРИНГ ГОРЯЧИХ ПАР
# ──────────────────────────────────────────────────────────────

async def hot_pairs_loop(session: aiohttp.ClientSession, fast_scanner=None):
    """
    Каждую секунду читает on-chain цены для горячих пар
    и вызывает fast_scanner если он подключён.
    """
    log.info("On-chain монитор горячих пар запущен")

    while True:
        if not hot_pairs:
            await asyncio.sleep(1)
            continue

        t0 = time.monotonic()
        active = list(hot_pairs.items())

        # Параллельно получаем on-chain цены всех горячих пар
        tasks = [
            get_onchain_price(hp.pool, session)
            for _, hp in active
        ]
        prices = await asyncio.gather(*tasks, return_exceptions=True)

        for (sym, hp), price in zip(active, prices):
            if isinstance(price, Exception) or price is None:
                continue

            fut_price = futures_prices.get(sym)
            if not fut_price:
                continue

            spread = (fut_price - price) / price
            hp.pool.dex_price = price
            hp.pool.last_updated = time.time()

            log.debug(
                "ON-CHAIN %s | F=%.6f D=%.6f | спред=%.3f%% | %s/%s",
                sym, fut_price, price, spread * 100,
                hp.pool.chain, hp.pool.version,
            )

            # Передаём в торговый модуль
            if fast_scanner:
                from fast_dex_scanner import SpreadTick
                tick = SpreadTick(
                    symbol=sym,
                    chain=hp.pool.chain,
                    futures_price=fut_price,
                    dex_price=price,
                    spread_pct=spread,
                    latency_ms=(time.monotonic() - t0) * 1000,
                )
                if abs(spread) >= SPREAD_ENTRY_PCT:
                    await fast_scanner.pm.on_spread(tick)
                elif sym in fast_scanner.pm.positions:
                    await fast_scanner.pm.check_position(
                        sym, spread, fut_price, price
                    )

        elapsed = time.monotonic() - t0
        await asyncio.sleep(max(0, 1.0 - elapsed))


# ──────────────────────────────────────────────────────────────
# BINANCE — ОБЪЁМЫ И ЦЕНЫ
# ──────────────────────────────────────────────────────────────

async def fetch_binance_volumes(session: aiohttp.ClientSession):
    """Обновить 24h объёмы всех USDM фьючерсов."""
    try:
        async with session.get(
            "https://fapi.binance.com/fapi/v1/ticker/24hr",
            timeout=aiohttp.ClientTimeout(total=10),
        ) as r:
            data = await r.json()
        for item in data:
            sym = item.get("symbol", "")
            if sym.endswith("USDT"):
                futures_volumes[sym] = float(item.get("quoteVolume", 0))
        log.info("Объёмы Binance обновлены: %d пар", len(futures_volumes))
    except Exception as e:
        log.error("Ошибка объёмов Binance: %s", e)


async def fetch_binance_funding_rates(session: aiohttp.ClientSession):
    """Обновить ставки финансирования для всех USDM фьючерсов."""
    try:
        async with session.get(
            "https://fapi.binance.com/fapi/v1/premiumIndex",
            timeout=aiohttp.ClientTimeout(total=10),
        ) as r:
            data = await r.json()
        for item in data:
            sym = item.get("symbol", "")
            if sym.endswith("USDT"):
                funding_rates[sym] = float(item.get("lastFundingRate", 0))
    except Exception as e:
        log.error("Ошибка funding rates Binance: %s", e)

async def binance_ws_loop():
    """WebSocket поток markPrice всех USDM фьючерсов."""
    url = "wss://fstream.binance.com/market/stream?streams=!markPrice@arr@1s"
    delay = 5
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=10) as ws:
                log.info("Binance WS подключён ✓")
                delay = 5
                async for raw in ws:
                    try:
                        msg   = json.loads(raw)
                        items = msg.get("data", msg) if isinstance(msg, dict) else msg
                        if isinstance(items, list):
                            now = time.time()
                            for item in items:
                                sym   = item.get("s", "")
                                price = item.get("p")
                                if sym and price:
                                    p = float(price)
                                    futures_prices[sym] = p
                                    
                                    
                                    # Filter: only store history for high volume pairs or hot pairs to save memory
                                    if sym in hot_pairs or (sym in futures_volumes and futures_volumes[sym] >= MIN_FUTURES_VOL_USD):
                                        if sym not in price_history:
                                            price_history[sym] = collections.deque(maxlen=60)
                                        price_history[sym].append((now, p))
                    except Exception:
                        pass
        except Exception as e:
            log.warning("Binance WS разрыв: %s. Реконнект через %ds", e, delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)


# ──────────────────────────────────────────────────────────────
# ГЛАВНЫЙ КЛАСС
# ──────────────────────────────────────────────────────────────

class MarketScanner:

    def __init__(self):
        self._running = True
        self.session: Optional[aiohttp.ClientSession] = None
        self.fast_scanner = None

        if TRADING_ENABLED:
            # Инициализируем fast_scanner с PositionManager
            from fast_dex_scanner import FastDexScanner
            self.fast_scanner = FastDexScanner()
            log.info("Торговый модуль подключён ✓")

    async def market_scan_loop(self):
        """Периодический широкий скан рынка."""
        # Первый скан — сразу после загрузки объёмов
        await asyncio.sleep(5)
        while self._running:
            log.info("── Скан рынка (%d пар в наблюдении) ──",
                     len([s for s, v in futures_volumes.items()
                          if MIN_FUTURES_VOL_USD <= v <= MAX_VOLUME_24H_USD]))
            await scan_market_once(self.session)
            await asyncio.sleep(MARKET_SCAN_INTERVAL)

    async def volume_refresh_loop(self):
        """Обновление объёмов Binance каждые 5 минут."""
        while self._running:
            await fetch_binance_volumes(self.session)
            await asyncio.sleep(BINANCE_VOL_REFRESH)

    async def funding_refresh_loop(self):
        """Обновление funding rates Binance каждые 5 минут."""
        while self._running:
            await fetch_binance_funding_rates(self.session)
            await asyncio.sleep(BINANCE_VOL_REFRESH)

    async def stats_loop(self):
        """Статистика каждые 60 секунд."""
        while self._running:
            await asyncio.sleep(60)

            # Разбивка горячих пар по сетям
            by_chain: dict[str, list] = {}
            for sym, hp in hot_pairs.items():
                ch = hp.pool.chain
                by_chain.setdefault(ch, []).append(
                    f"{sym}({hp.last_spread*100:.1f}%)"
                )

            chain_str = " | ".join(
                f"{ch}: {', '.join(syms)}"
                for ch, syms in by_chain.items()
            ) or "пусто"

            pm_status = (
                self.fast_scanner.pm.status_str()
                if self.fast_scanner and self.fast_scanner.pm
                else "торговля выкл"
            )
            sol_hot = sum(1 for hp in hot_pairs.values() if hp.pool.chain == "solana")
            evm_hot = len(hot_pairs) - sol_hot

            log.info(
                "СТАТ | futures: %d | горячих: %d (EVM=%d Sol=%d) | позиции: %s",
                len(futures_prices), len(hot_pairs), evm_hot, sol_hot, pm_status,
            )
            log.info("Горячий список: %s", chain_str)

    async def run(self):
        log.info("MarketScanner запуск | торговля=%s", "ВКЛ" if TRADING_ENABLED else "ВЫКЛ")
        log.info("Сети: EVM=%s | Solana=Jupiter API", SCAN_CHAINS_EVM)
        log.info("Фильтры: vol24 $%.0fK–$%.0fM | liq>$%.0fK | спред>%.1f%%",
                 MIN_VOLUME_24H_USD / 1000, MAX_VOLUME_24H_USD / 1e6,
                 MIN_LIQUIDITY_USD / 1000, SPREAD_DETECT_PCT * 100)

        connector = aiohttp.TCPConnector(limit=30, ssl=True)
        self.session = aiohttp.ClientSession(connector=connector)

        if self.fast_scanner and self.fast_scanner.pm:
            self.fast_scanner.pm.start()

        tasks = [
            asyncio.create_task(binance_ws_loop(),                        name="binance_ws"),
            asyncio.create_task(self.volume_refresh_loop(),               name="vol_refresh"),
            asyncio.create_task(self.funding_refresh_loop(),              name="fund_refresh"),
            asyncio.create_task(self.market_scan_loop(),                  name="market_scan"),
            asyncio.create_task(
                hot_pairs_loop(self.session, self.fast_scanner),          name="hot_pairs_evm"
            ),
            # Solana — отдельный цикл через Jupiter API
            asyncio.create_task(
                solana_jupiter_loop(self.session),                        name="solana_jupiter"
            ),
            asyncio.create_task(self.stats_loop(),                        name="stats"),
        ]

        log.info("Ожидаем Binance WS данных...")
        try:
            await asyncio.gather(*tasks)
        except asyncio.CancelledError:
            pass
        finally:
            self._running = False
            if self.fast_scanner and self.fast_scanner.pm:
                self.fast_scanner.pm.stop()
                self.fast_scanner.pm.print_summary()
            for t in tasks:
                t.cancel()
            await self.session.close()
            log.info("MarketScanner остановлен")


# ──────────────────────────────────────────────────────────────
# ТОЧКА ВХОДА
# ──────────────────────────────────────────────────────────────

async def main():
    scanner = MarketScanner()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(
            sig, lambda: asyncio.create_task(_shutdown(scanner))
        )
    await scanner.run()


async def _shutdown(scanner: MarketScanner):
    log.info("Получен сигнал остановки...")
    scanner._running = False


if __name__ == "__main__":
    asyncio.run(main())
