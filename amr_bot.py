#!/usr/bin/env python3
"""
ADAPTIVE MOMENTUM–REVERSION v3.3-final Standalone Bot
======================================================

Clean, minimal version focused on reliability.
"""

import asyncio
import os
import sys
import logging
import time
import numpy as np
from typing import Dict, Optional
from pathlib import Path

# Load .env
try:
    from dotenv import load_dotenv
    load_dotenv(Path(__file__).parent / ".env")
except:
    # Manual loading if dotenv not available
    env_file = Path(__file__).parent / ".env"
    if env_file.exists():
        for line in env_file.read_text().splitlines():
            if line.strip() and not line.startswith('#'):
                k, v = line.split('=', 1)
                os.environ[k.strip()] = v.strip()

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

try:
    import ccxt
    from regime_detector_v2 import RegimeDetector
    from signal_generator_v3 import (
        SignalContext, compute_entry_score, validate_entry_frequency,
        calculate_ema, calculate_rsi, calculate_atr, calculate_macd,
        check_breakout_or_retest, check_bb_exit_reentry
    )
    from exit_logic_v3 import calculate_exit_levels
    from risk_manager_v3 import PositionManager, RiskManager
except ImportError as e:
    print(f"❌ Import failed: {e}")
    sys.exit(1)

# ═════════════════════════════════════════════════════════════════════════════
#  CONFIG
# ═════════════════════════════════════════════════════════════════════════════

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[logging.StreamHandler()]
)
logger = logging.getLogger("AMR")

API_KEY = os.getenv("API_KEY", "")
API_SECRET = os.getenv("API_SECRET", "")
USE_TESTNET = os.getenv("USE_TESTNET", "true").lower() == "true"
AMR_MIN_SCORE = int(os.getenv("AMR_MIN_SCORE", "70"))
AMR_SIZE_USD = float(os.getenv("AMR_SIZE_USD", "20.0"))
AMR_LEVERAGE = int(os.getenv("AMR_LEVERAGE", "5"))
DEPOSIT_USD = float(os.getenv("DEPOSIT_USD", "1000"))
AMR_SYMBOLS = [s.strip() for s in os.getenv("TRADE_SYMBOLS", "BTC/USDT:USDT,ETH/USDT:USDT").split(",")]

# ═════════════════════════════════════════════════════════════════════════════
#  BOT
# ═════════════════════════════════════════════════════════════════════════════

class AMRBot:
    def __init__(self):
        self.exchange = None
        self.positions: Dict = {}
        self.detectors = {}
        self.position_manager = PositionManager()
        self.risk_manager = RiskManager(DEPOSIT_USD)
        self.scan_counter = 0
        self.last_entry_time = {}

    def init_exchange(self):
        """Initialize Binance"""
        try:
            if USE_TESTNET:
                self.exchange = ccxt.binanceusdm({
                    'apiKey': API_KEY,
                    'secret': API_SECRET,
                    'sandbox': True,
                    'enableRateLimit': True,
                    'rateLimit': 100,
                })
                logger.info("✅ Connected to Binance TESTNET")
            else:
                self.exchange = ccxt.binanceusdm({
                    'apiKey': API_KEY,
                    'secret': API_SECRET,
                    'sandbox': False,
                    'enableRateLimit': True,
                    'rateLimit': 100,
                })
                logger.info("✅ Connected to Binance LIVE")

            self.exchange.load_markets()
            logger.info(f"📊 Loaded {len(self.exchange.symbols)} markets")
        except Exception as e:
            logger.error(f"❌ Exchange init failed: {e}")
            sys.exit(1)

    async def fetch_candles_async(self, symbol: str, tf: str, limit: int) -> Optional[list]:
        """Fetch OHLCV with timeout"""
        try:
            # Run in thread pool with timeout
            loop = asyncio.get_event_loop()
            candles = await asyncio.wait_for(
                loop.run_in_executor(None, self.exchange.fetch_ohlcv, symbol, tf, limit),
                timeout=3.0
            )
            return candles if candles else None
        except asyncio.TimeoutError:
            logger.debug(f"Timeout: {symbol} {tf}")
            return None
        except Exception as e:
            logger.debug(f"Fetch {symbol} {tf}: {str(e)[:50]}")
            return None
    
    def fetch_candles(self, symbol: str, tf: str, limit: int) -> Optional[list]:
        """Fetch OHLCV (sync wrapper)"""
        try:
            candles = self.exchange.fetch_ohlcv(symbol, tf, limit=limit)
            return candles if candles else None
        except Exception as e:
            logger.debug(f"Fetch {symbol} {tf}: {str(e)[:50]}")
            return None

    def candles_to_dict(self, candles: list) -> list:
        """Convert to dict"""
        return [
            {
                "open": float(c[1]),
                "high": float(c[2]),
                "low": float(c[3]),
                "close": float(c[4]),
                "volume": float(c[5]) if len(c) > 5 else 1.0,
            }
            for c in candles
        ]

    def get_detector(self, symbol: str) -> RegimeDetector:
        if symbol not in self.detectors:
            self.detectors[symbol] = RegimeDetector()
        return self.detectors[symbol]

    async def scan(self):
        """Scan all symbols"""
        self.scan_counter += 1

        if self.scan_counter % 60 == 1:
            logger.info(f"📡 Scan #{self.scan_counter} | {len(AMR_SYMBOLS)} symbols")

        for symbol in AMR_SYMBOLS:
            try:
                if symbol in self.positions:
                    continue

                # 15m regime with timeout
                c15 = await self.fetch_candles_async(symbol, "15m", 100)
                if not c15 or len(c15) < 50:
                    continue

                regime = self.get_detector(symbol).detect(self.candles_to_dict(c15))
                if regime.regime == "NEUTRAL":
                    continue

                # 5m entry with timeout
                c5 = await self.fetch_candles_async(symbol, "5m", 100)
                if not c5 or len(c5) < 50:
                    continue

                c5d = self.candles_to_dict(c5)
                closes = np.array([x["close"] for x in c5d])
                highs = np.array([x["high"] for x in c5d])
                lows = np.array([x["low"] for x in c5d])
                vols = np.array([x["volume"] for x in c5d])

                price = closes[-1]
                atr = calculate_atr(highs, lows, closes, 14)

                if atr / price < 0.0015:
                    continue

                ema20 = calculate_ema(closes, 20)
                ema50 = calculate_ema(closes, 50)
                rsi = calculate_rsi(closes, 14)
                _, _, macd_h = calculate_macd(closes)

                rvol = vols[-1] / np.mean(vols[-20:]) if np.mean(vols[-20:]) > 0 else 1.0

                # Entry
                side = None
                if regime.regime == "TREND_BULL" and ema20 > ema50:
                    if check_breakout_or_retest(closes, highs, lows, ema20, "LONG", atr):
                        side = "LONG"
                elif regime.regime == "TREND_BEAR" and ema20 < ema50:
                    if check_breakout_or_retest(closes, highs, lows, ema20, "SHORT", atr):
                        side = "SHORT"
                elif regime.regime == "SIDEWAYS":
                    bb = check_bb_exit_reentry(closes)
                    if (bb["exited_upper"] or bb["exited_lower"]) and bb["returned_inside"]:
                        side = "LONG" if price < np.mean(closes[-20:]) else "SHORT"

                if not side:
                    continue

                # Score
                ctx = SignalContext(
                    regime=regime.regime,
                    structure=regime.structure,
                    side=side,
                    price=price,
                    atr=atr,
                    adx=regime.adx,
                    rvol=rvol,
                    ema20=ema20,
                    ema50=ema50,
                    rsi=rsi,
                    macd_hist=float(macd_h),
                    bb_exited=False,
                    bb_inside=True,
                    bos=regime.bos,
                    choch=regime.choch,
                    bos_last_3_candles=regime.bos,
                    breakout_or_retest=check_breakout_or_retest(closes, highs, lows, ema20, side, atr),
                )

                score = compute_entry_score(ctx).total

                # Checks
                ok, _ = self.position_manager.can_open_position(symbol, side, regime.regime)
                if not ok or score < AMR_MIN_SCORE or not validate_entry_frequency(symbol, self.last_entry_time, 15):
                    continue

                # ✅ ENTRY
                logger.info(f"🟢 {symbol} {side} | score={score} rvol={rvol:.2f} regime={regime.regime}")

                try:
                    amount = (AMR_SIZE_USD * AMR_LEVERAGE / price)
                    amount = self.exchange.amount_to_precision(symbol, amount)
                    trade_side = 'buy' if side == 'LONG' else 'sell'
                    order = self.exchange.create_order(symbol, 'market', trade_side, float(amount))
                    
                    self.positions[symbol] = {
                        "side": side,
                        "entry": price,
                        "amount": float(amount),
                        "time": int(time.time()),
                        "score": score,
                    }
                    self.last_entry_time[symbol] = time.time()
                except Exception as e:
                    logger.error(f"Entry {symbol}: {e}")

            except Exception as e:
                logger.debug(f"Scan {symbol}: {e}")

    async def main(self):
        logger.info("=" * 70)
        logger.info("🚀 AMR v3.3-final Standalone | Mode: TESTNET" if USE_TESTNET else "LIVE")
        logger.info(f"   Symbols: {len(AMR_SYMBOLS)} | Min score: {AMR_MIN_SCORE}")
        logger.info(f"   Size: ${AMR_SIZE_USD} x{AMR_LEVERAGE} | Deposit: ${DEPOSIT_USD}")
        logger.info("=" * 70)

        self.init_exchange()

        while True:
            try:
                await self.scan()
                await asyncio.sleep(5)
            except KeyboardInterrupt:
                logger.info("⏹️  Shutdown")
                break
            except Exception as e:
                logger.error(f"Loop error: {e}")
                await asyncio.sleep(10)

# ═════════════════════════════════════════════════════════════════════════════
#  MAIN
# ═════════════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    bot = AMRBot()
    asyncio.run(bot.main())
