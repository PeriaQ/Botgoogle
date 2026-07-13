#!/usr/bin/env python3
"""
AMR v3.3-final Production Bot - Final Version
==============================================
Clean, production-ready autonomous trading bot for Binance Futures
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
#  CONFIGURATION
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
#  PRODUCTION BOT
# ═════════════════════════════════════════════════════════════════════════════

class AMRBotProduction:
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
        """Initialize Binance Futures connection"""
        try:
            self.exchange = ccxt.binanceusdm({
                'apiKey': os.getenv('API_KEY'),
                'secret': os.getenv('API_SECRET'),
                'sandbox': USE_TESTNET,
                'enableRateLimit': True,
                'rateLimit': 50,
            })
            self.exchange.load_markets()
            logger.info(f"✅ Connected to Binance {'TESTNET' if USE_TESTNET else 'LIVE'} | {len(self.exchange.symbols)} pairs loaded")
        except Exception as e:
            logger.error(f"❌ Exchange init failed: {e}")
            sys.exit(1)

    def fetch_candles(self, symbol: str, tf: str) -> Optional[list]:
        """Fetch OHLCV candles"""
        try:
            candles = self.exchange.fetch_ohlcv(symbol, tf, limit=100)
            return candles if candles and len(candles) >= 50 else None
        except Exception as e:
            logger.debug(f"Fetch {symbol}: {str(e)[:60]}")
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
        """Perform one complete scan of all symbols"""
        self.scan_count += 1

        if self.scan_count % 120 == 1:
            logger.info(f"📡 Scan #{self.scan_count} | {len(AMR_SYMBOLS)} symbols")

        entry_count = 0

        for symbol in AMR_SYMBOLS:
            try:
                if symbol in self.positions:
                    continue

                # STEP 1: Fetch 15m candles and detect regime
                c15 = self.fetch_candles(symbol, "15m")
                if not c15:
                    continue

                regime = self.get_detector(symbol).detect(self.candles_to_list(c15))
                if regime.regime == "NEUTRAL":
                    continue

                # STEP 2: Fetch 5m candles and prepare data
                c5 = self.fetch_candles(symbol, "5m")
                if not c5:
                    continue

                c5d = self.candles_to_list(c5)
                closes = np.array([x["close"] for x in c5d])
                highs = np.array([x["high"] for x in c5d])
                lows = np.array([x["low"] for x in c5d])
                vols = np.array([x["volume"] for x in c5d])

                price = closes[-1]
                atr = calculate_atr(highs, lows, closes, 14)

                if atr / price < 0.0015:
                    continue

                # STEP 3: Calculate indicators
                ema20 = calculate_ema(closes, 20)
                ema50 = calculate_ema(closes, 50)
                rsi = calculate_rsi(closes, 14)
                _, _, macd_h = calculate_macd(closes)
                rvol = vols[-1] / np.mean(vols[-20:]) if np.mean(vols[-20:]) > 0 else 1.0

                # STEP 4: Determine entry side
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

                # STEP 5: Calculate entry score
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

                # STEP 6: Validate constraints
                ok, reason = self.position_manager.can_open_position(symbol, side, regime.regime)
                if not ok or score < AMR_MIN_SCORE or not validate_entry_frequency(symbol, self.last_entry_time, 15):
                    continue

                # ✅ ENTRY SIGNAL TRIGGERED
                logger.info(f"🟢 ENTRY | {symbol} {side:5s} | score={score:3.0f} | rvol={rvol:5.2f} | regime={regime.regime}")
                entry_count += 1

                try:
                    # Place market order
                    amount = (AMR_SIZE_USD * AMR_LEVERAGE) / price
                    amount = self.exchange.amount_to_precision(symbol, amount)
                    order = self.exchange.create_order(symbol, 'market', side.lower(), float(amount))

                    # Record position
                    self.positions[symbol] = {
                        "side": side,
                        "entry_price": price,
                        "amount": float(amount),
                        "timestamp": int(time.time()),
                        "score": score,
                    }
                    self.last_entry_time[symbol] = time.time()

                except Exception as e:
                    logger.error(f"Order error for {symbol}: {e}")

            except Exception as e:
                logger.debug(f"Scan error {symbol}: {e}")

        if entry_count > 0:
            self.save_state()

    def save_state(self):
        """Save trading state to disk"""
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
        logger.info("=" * 80)
        logger.info("🚀 ADAPTIVE MOMENTUM–REVERSION v3.3-final | Production Bot")
        logger.info(f"   Environment: {'TESTNET' if USE_TESTNET else 'LIVE'}")
        logger.info(f"   Symbols: {len(AMR_SYMBOLS)}")
        logger.info(f"   Min Entry Score: {AMR_MIN_SCORE}")
        logger.info(f"   Position Size: ${AMR_SIZE_USD} × {AMR_LEVERAGE}x leverage")
        logger.info(f"   Initial Deposit: ${DEPOSIT_USD}")
        logger.info("=" * 80)

        self.init_exchange()
        logger.info("✅ Bot ready. Starting main loop...")

        try:
            while True:
                try:
                    self.scan_once()
                    time.sleep(5)
                except KeyboardInterrupt:
                    logger.info("⏹️ Shutdown signal received")
                    break
                except Exception as e:
                    logger.error(f"Scan exception: {e}")
                    time.sleep(10)
        finally:
            logger.info("👋 Bot stopped")

# ═════════════════════════════════════════════════════════════════════════════
#  ENTRY POINT
# ═════════════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    bot = AMRBotProduction()
    bot.run()
