#!/usr/bin/env python3
"""
AMR v3.3-final Standalone Bot
==============================
Synchronous, production-ready trading bot
"""

import os
import sys
import time
import logging
import json
import numpy as np
from pathlib import Path
from typing import Dict, Optional

# Load .env
env_file = Path(__file__).parent / ".env"
if env_file.exists():
    for line in env_file.read_text().splitlines():
        if line.strip() and not line.startswith('#'):
            k, v = line.split('=', 1)
            os.environ[k.strip()] = v.strip()

sys.path.insert(0, str(Path(__file__).parent))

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
    format='%(asctime)s %(levelname)s: %(message)s'
)
logger = logging.getLogger("AMR")

USE_TESTNET = os.getenv("USE_TESTNET", "true").lower() == "true"
AMR_MIN_SCORE = int(os.getenv("AMR_MIN_SCORE", "70"))
AMR_SIZE_USD = float(os.getenv("AMR_SIZE_USD", "20.0"))
AMR_LEVERAGE = int(os.getenv("AMR_LEVERAGE", "5"))
DEPOSIT_USD = float(os.getenv("DEPOSIT_USD", "1000"))
TRADE_SYMBOLS = os.getenv("TRADE_SYMBOLS", "BTC/USDT:USDT,ETH/USDT:USDT").split(",")
AMR_SYMBOLS = [s.strip() for s in TRADE_SYMBOLS if s.strip()]

# ═════════════════════════════════════════════════════════════════════════════
#  BOT
# ═════════════════════════════════════════════════════════════════════════════

class AMRBotSync:
    def __init__(self):
        self.exchange = None
        self.positions: Dict = {}
        self.detectors = {}
        self.position_manager = PositionManager()
        self.risk_manager = RiskManager(DEPOSIT_USD)
        self.scan_count = 0
        self.last_entry_time = {}
        self.state_file = Path(__file__).parent / "amr_state.json"

    def init_exchange(self):
        """Initialize Binance connection"""
        try:
            self.exchange = ccxt.binanceusdm({
                'apiKey': os.getenv('API_KEY'),
                'secret': os.getenv('API_SECRET'),
                'sandbox': USE_TESTNET,
                'enableRateLimit': True,
                'rateLimit': 50,
            })
            self.exchange.load_markets()
            logger.info(f"✅ Connected to Binance {'TESTNET' if USE_TESTNET else 'LIVE'} | {len(self.exchange.symbols)} pairs")
        except Exception as e:
            logger.error(f"❌ Exchange init failed: {e}")
            sys.exit(1)

    def fetch_candles(self, symbol: str, tf: str) -> Optional[list]:
        """Fetch candles with error handling"""
        try:
            candles = self.exchange.fetch_ohlcv(symbol, tf, limit=100)
            if not candles or len(candles) < 50:
                return None
            return candles
        except Exception as e:
            logger.debug(f"Fetch error {symbol}: {str(e)[:60]}")
            return None

    def candles_to_list(self, candles: list) -> list:
        """Convert CCXT candles to dict list"""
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

    def scan_once(self):
        """Scan all symbols once"""
        self.scan_count += 1
        print(f"[SCAN START #{self.scan_count}]", flush=True)

        if self.scan_count % 120 == 1:  # Log every 2h at 5s interval
            logger.info(f"📡 Scan #{self.scan_count} | {len(AMR_SYMBOLS)} symbols")

        entry_count = 0
        for i, symbol in enumerate(AMR_SYMBOLS):
            print(f"  [{i+1}/{len(AMR_SYMBOLS)}] {symbol}...", end=' ', flush=True)
            try:
                if symbol in self.positions:
                    print("SKIP")
                    continue

                # Step 1: Fetch 15m
                c15 = self.fetch_candles(symbol, "15m")
                if not c15:
                    print("NO_15m")
                    continue

                # Step 2: Detect regime
                regime = self.get_detector(symbol).detect(self.candles_to_list(c15))
                if regime.regime == "NEUTRAL":
                    print("NEUTRAL")
                    continue

                # Step 3: Fetch 5m
                c5 = self.fetch_candles(symbol, "5m")
                if not c5:
                    print("NO_5m")
                    continue

                # Step 4: Prepare data
                c5d = self.candles_to_list(c5)
                closes = np.array([x["close"] for x in c5d])
                highs = np.array([x["high"] for x in c5d])
                lows = np.array([x["low"] for x in c5d])
                vols = np.array([x["volume"] for x in c5d])

                price = closes[-1]
                atr = calculate_atr(highs, lows, closes, 14)

                if atr / price < 0.0015:
                    print("LO_VOL")
                    continue

                # Step 5: Calculate indicators
                ema20 = calculate_ema(closes, 20)
                ema50 = calculate_ema(closes, 50)
                rsi = calculate_rsi(closes, 14)
                _, _, macd_h = calculate_macd(closes)
                rvol = vols[-1] / np.mean(vols[-20:]) if np.mean(vols[-20:]) > 0 else 1.0

                # Step 6: Determine entry side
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
                    print("NO_SIDE")
                    continue

                print(f"ENTRY_CANDIDATE", end=' ', flush=True)

                # Step 7: Calculate score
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
                print(f"score={score}", end=' ', flush=True)

                # Step 8: Check constraints
                ok, reason = self.position_manager.can_open_position(symbol, side, regime.regime)
                if not ok:
                    print(f"NO_LIMIT")
                    continue

                if score < AMR_MIN_SCORE:
                    print(f"LO_SCORE")
                    continue

                if not validate_entry_frequency(symbol, self.last_entry_time, 15):
                    print(f"FREQ_LIMIT")
                    continue

                # 🟢 VALID ENTRY SIGNAL
                logger.info(f"🟢 ENTRY {symbol} {side:5s} | score={score:3.0f}")
                entry_count += 1

            except Exception as e:
                print(f"ERROR: {str(e)[:30]}")

        print(f"[SCAN END #{self.scan_count}] {entry_count} entries")


    def save_state(self):
        """Save positions to disk"""
        try:
            state = {
                "positions": self.positions,
                "last_entry_time": self.last_entry_time,
                "timestamp": int(time.time()),
            }
            self.state_file.write_text(json.dumps(state, indent=2))
        except Exception as e:
            logger.debug(f"State save error: {e}")

    def run(self):
        """Main bot loop"""
        logger.info("=" * 75)
        logger.info("🚀 AMR v3.3-final Production Bot")
        logger.info(f"   Mode: {'TESTNET' if USE_TESTNET else 'LIVE'}")
        logger.info(f"   Symbols: {len(AMR_SYMBOLS)}")
        logger.info(f"   Min Score: {AMR_MIN_SCORE}")
        logger.info(f"   Position Size: ${AMR_SIZE_USD} × {AMR_LEVERAGE}x")
        logger.info("=" * 75)

        self.init_exchange()
        logger.info("🟢 Bot started. Scanning...")

        try:
            while True:
                try:
                    self.scan_once()
                    time.sleep(5)
                except KeyboardInterrupt:
                    logger.info("⏹️  Shutdown")
                    break
                except Exception as e:
                    logger.error(f"Scan error: {e}")
                    time.sleep(10)
        except KeyboardInterrupt:
            logger.info("⏹️  Shutdown")

# ═════════════════════════════════════════════════════════════════════════════
#  MAIN
# ═════════════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    bot = AMRBotSync()
    bot.run()
