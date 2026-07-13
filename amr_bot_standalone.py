#!/usr/bin/env python3
"""
ADAPTIVE MOMENTUM–REVERSION v3.3-final Standalone Bot
======================================================

Completely independent trading bot without v8_3 dependency.
Implements full v3.3-final strategy with:
- Binance Futures API integration
- Regime detection (TREND/SIDEWAYS/NEUTRAL)
- BOS/ChoCh entry validation
- Hierarchical scoring (BASE +40 → ≥70)
- Multi-level exit (TP1/TP2/TP3 + Time exit)
- Risk management & position tracking
"""

import asyncio
import os
import sys
import logging
import time
import json
from typing import Dict, List, Optional, Tuple
from datetime import datetime, timedelta
import numpy as np

# Add bot directory to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# Import custom modules
try:
    import ccxt
    from regime_detector_v2 import RegimeDetector, RegimeResult
    from signal_generator_v3 import (
        SignalContext, compute_entry_score, validate_entry_frequency,
        calculate_ema, calculate_rsi, calculate_atr, calculate_macd,
        check_breakout_or_retest, check_bb_exit_reentry
    )
    from exit_logic_v3 import calculate_exit_levels, check_take_profit, check_stop_loss, ExitLevels
    from risk_manager_v3 import PositionManager, RiskManager
except ImportError as e:
    print(f"❌ Import error: {e}")
    print("Make sure all custom modules are in bot/ directory")
    sys.exit(1)

# ═══════════════════════════════════════════════════════════════════════════
#  LOGGING SETUP
# ═══════════════════════════════════════════════════════════════════════════

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s: %(message)s',
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler('/tmp/amr_standalone.log')
    ]
)
logger = logging.getLogger("AMR_BOT")

# ═══════════════════════════════════════════════════════════════════════════
#  CONFIGURATION FROM ENV
# ═══════════════════════════════════════════════════════════════════════════

API_KEY = os.getenv("API_KEY", "")
API_SECRET = os.getenv("API_SECRET", "")
USE_TESTNET = os.getenv("USE_TESTNET", "true").lower() == "true"

# Strategy config
AMR_MIN_SCORE = int(os.getenv("AMR_MIN_SCORE", "70"))
AMR_SIZE_USD = float(os.getenv("AMR_SIZE_USD", "20.0"))
AMR_LEVERAGE = int(os.getenv("AMR_LEVERAGE", "5"))
DEPOSIT_USD = float(os.getenv("DEPOSIT_USD", "1000"))
AMR_SYMBOLS_RAW = os.getenv("TRADE_SYMBOLS", "BTC/USDT:USDT,ETH/USDT:USDT,BNB/USDT:USDT,SOL/USDT:USDT")
AMR_SYMBOLS = [s.strip() for s in AMR_SYMBOLS_RAW.split(",")]

# ═══════════════════════════════════════════════════════════════════════════
#  GLOBAL STATE
# ═══════════════════════════════════════════════════════════════════════════

class AMRBot:
    """Standalone AMR v3.3-final bot"""

    def __init__(self):
        self.exchange = None
        self.positions: Dict[str, Dict] = {}
        self.exit_levels: Dict[str, ExitLevels] = {}
        self.last_entry_time: Dict[str, float] = {}
        self.regime_detectors: Dict[str, RegimeDetector] = {}
        self.position_manager = PositionManager()
        self.risk_manager = RiskManager(DEPOSIT_USD)
        self.ohlcv_cache: Dict[str, List] = {}
        self.scan_counter = 0
        self.last_regime_check = 0
        self.regime_check_interval = 60  # seconds

        logger.info("🚀 AMR v3.3-final Bot initialized")

    def setup_exchange(self):
        """Initialize Binance connection"""
        try:
            if USE_TESTNET:
                self.exchange = ccxt.binanceusdm({
                    'apiKey': API_KEY,
                    'secret': API_SECRET,
                    'sandbox': True,
                })
                logger.info("✅ Connected to Binance TESTNET")
            else:
                self.exchange = ccxt.binanceusdm({
                    'apiKey': API_KEY,
                    'secret': API_SECRET,
                    'sandbox': False,
                })
                logger.info("✅ Connected to Binance LIVE")

            # Load markets
            self.exchange.load_markets()
            logger.info(f"📊 Loaded {len(self.exchange.symbols)} trading pairs")

        except Exception as e:
            logger.error(f"❌ Failed to connect to Binance: {e}")
            sys.exit(1)

    def fetch_ohlcv(self, symbol: str, timeframe: str = "5m", limit: int = 100) -> Optional[List]:
        """Fetch OHLCV data"""
        try:
            candles = self.exchange.fetch_ohlcv(symbol, timeframe, limit=limit)
            return candles
        except Exception as e:
            logger.debug(f"Error fetching {symbol} {timeframe}: {e}")
            return None

    def candles_to_dict(self, candles: List) -> List[Dict]:
        """Convert OHLCV array to dict list"""
        result = []
        for c in candles:
            if len(c) >= 5:
                result.append({
                    "open": float(c[1]),
                    "high": float(c[2]),
                    "low": float(c[3]),
                    "close": float(c[4]),
                    "volume": float(c[5]) if len(c) > 5 else 1.0,
                })
        return result

    def get_detector(self, symbol: str) -> RegimeDetector:
        """Get or create regime detector"""
        if symbol not in self.regime_detectors:
            self.regime_detectors[symbol] = RegimeDetector()
        return self.regime_detectors[symbol]

    async def open_position(
        self,
        symbol: str,
        side: str,
        entry_price: float,
        atr: float,
        regime: str,
        score: int,
    ) -> bool:
        """Open a position"""
        try:
            # Calculate sizing
            risk_pct = self.risk_manager.get_risk_per_trade(score)
            risk_usd = DEPOSIT_USD * risk_pct
            position_usd = AMR_SIZE_USD
            amount = position_usd * AMR_LEVERAGE / entry_price

            # Precision
            symbol_info = self.exchange.market(symbol)
            amount = self.exchange.amount_to_precision(symbol, amount)

            # Place order
            order = self.exchange.create_order(
                symbol,
                'market',
                side.lower(),
                float(amount),
                entry_price
            )

            # Calculate exit levels
            exit_levels = calculate_exit_levels(
                entry_price=entry_price,
                atr=atr,
                side=side,
                regime=regime,
            )
            exit_levels.position_id = f"{symbol}:{int(time.time())}"

            # Store position
            self.positions[symbol] = {
                "side": side,
                "entry_price": entry_price,
                "amount": float(amount),
                "entry_time": int(time.time()),
                "order_id": order.get("id"),
                "score": score,
                "regime": regime,
            }

            self.exit_levels[symbol] = exit_levels
            self.last_entry_time[symbol] = time.time()

            logger.info(
                f"🟢 ENTRY {symbol} {side} @ {entry_price:.4f} "
                f"| amount={amount:.6f} | score={score} | regime={regime}"
            )
            return True

        except Exception as e:
            logger.error(f"❌ Failed to open position {symbol}: {e}")
            return False

    async def close_position(self, symbol: str, reason: str = "MANUAL") -> bool:
        """Close a position"""
        try:
            if symbol not in self.positions:
                return False

            pos = self.positions[symbol]
            side = "SHORT" if pos["side"] == "LONG" else "LONG"
            amount = pos["amount"]

            order = self.exchange.create_order(
                symbol,
                'market',
                side.lower(),
                float(amount)
            )

            exit_price = order.get("average", 0)
            pnl = (exit_price - pos["entry_price"]) * amount if pos["side"] == "LONG" else (pos["entry_price"] - exit_price) * amount

            logger.info(
                f"🔴 EXIT {symbol} {pos['side']} @ {exit_price:.4f} "
                f"| PnL=${pnl:.2f} | Reason: {reason}"
            )

            # Record in risk manager
            self.risk_manager.record_trade_result(pnl, pos["amount"])

            # Cleanup
            del self.positions[symbol]
            self.exit_levels.pop(symbol, None)

            return True

        except Exception as e:
            logger.error(f"❌ Failed to close position {symbol}: {e}")
            return False

    async def scan_signals(self):
        """Main signal scanning loop"""
        self.scan_counter += 1

        if self.scan_counter % 60 == 1:
            logger.info(
                f"📡 Scan #{self.scan_counter} | Mode: 15m regime + 5m entry | Symbols: {len(AMR_SYMBOLS)}"
            )

        for symbol in AMR_SYMBOLS:
            try:
                # Skip if already in position
                if symbol in self.positions:
                    logger.debug(f"⏭️ {symbol}: already in position")
                    continue

                logger.debug(f"🔍 Scanning {symbol}...")

                # Get 15m candles for regime
                logger.debug(f"  → Fetching 15m candles...")
                candles_15m = self.fetch_ohlcv(symbol, "15m", limit=100)
                if not candles_15m or len(candles_15m) < 50:
                    logger.debug(f"  ❌ 15m: insufficient data ({len(candles_15m) if candles_15m else 0})")
                    continue

                logger.debug(f"  → Detecting regime...")
                detector = self.get_detector(symbol)
                candles_dict = self.candles_to_dict(candles_15m)
                regime_result = detector.detect(candles_dict)

                logger.debug(f"  ✓ Regime: {regime_result.regime}")

                if regime_result.regime == "NEUTRAL":
                    continue

                # Get 5m candles for entry
                logger.debug(f"  → Fetching 5m candles...")
                candles_5m = self.fetch_ohlcv(symbol, "5m", limit=100)
                if not candles_5m or len(candles_5m) < 50:
                    logger.debug(f"  ❌ 5m: insufficient data")
                    continue

                candles_5m_dict = self.candles_to_dict(candles_5m)
                closes_5m = np.array([c["close"] for c in candles_5m_dict])
                highs_5m = np.array([c["high"] for c in candles_5m_dict])
                lows_5m = np.array([c["low"] for c in candles_5m_dict])
                volumes_5m = np.array([c["volume"] for c in candles_5m_dict])

                price = closes_5m[-1]
                atr = calculate_atr(highs_5m, lows_5m, closes_5m, 14)
                ema20 = calculate_ema(closes_5m, 20)
                ema50 = calculate_ema(closes_5m, 50)
                rsi = calculate_rsi(closes_5m, 14)
                macd_line, _, macd_hist = calculate_macd(closes_5m)

                # ATR filter
                if atr / price < 0.0015:
                    logger.debug(f"  ❌ ATR too low: {atr/price:.6f}")
                    continue

                # RVOL
                avg_vol = float(np.mean(volumes_5m[-20:]))
                rvol = float(volumes_5m[-1]) / avg_vol if avg_vol > 0 else 1.0

                logger.debug(f"  ✓ Price={price:.4f} ATR={atr:.4f} RVOL={rvol:.2f} RSI={rsi:.1f}")

                # Entry validation
                entry_valid = False
                side = None

                if regime_result.regime.startswith("TREND"):
                    if regime_result.regime == "TREND_BULL":
                        if ema20 > ema50 and check_breakout_or_retest(closes_5m, highs_5m, lows_5m, ema20, "LONG", atr):
                            entry_valid = True
                            side = "LONG"
                    elif regime_result.regime == "TREND_BEAR":
                        if ema20 < ema50 and check_breakout_or_retest(closes_5m, highs_5m, lows_5m, ema20, "SHORT", atr):
                            entry_valid = True
                            side = "SHORT"

                elif regime_result.regime == "SIDEWAYS":
                    bb_info = check_bb_exit_reentry(closes_5m)
                    if (bb_info["exited_upper"] or bb_info["exited_lower"]) and bb_info["returned_inside"]:
                        entry_valid = True
                        side = "LONG" if price < np.mean(closes_5m[-20:]) else "SHORT"
                else:
                    bb_info = {"exited_upper": False, "exited_lower": False, "returned_inside": False}

                if not entry_valid or not side:
                    logger.debug(f"  ❌ Entry not valid")
                    continue

                logger.debug(f"  ✓ Entry valid for {side}")

                # Scoring
                signal_ctx = SignalContext(
                    regime=regime_result.regime,
                    structure=regime_result.structure,
                    side=side,
                    price=price,
                    atr=atr,
                    adx=regime_result.adx,
                    rvol=rvol,
                    ema20=ema20,
                    ema50=ema50,
                    rsi=rsi,
                    macd_hist=float(macd_hist),
                    bb_exited=bb_info.get("exited_upper", False) or bb_info.get("exited_lower", False),
                    bb_inside=bb_info.get("returned_inside", False),
                    bos=regime_result.bos,
                    choch=regime_result.choch,
                    bos_last_3_candles=regime_result.bos,
                    breakout_or_retest=check_breakout_or_retest(closes_5m, highs_5m, lows_5m, ema20, side, atr),
                )

                score_result = compute_entry_score(signal_ctx)
                final_score = score_result.total

                logger.debug(f"  ✓ Score: {final_score}")

                # Position check
                can_open, reason = self.position_manager.can_open_position(symbol, side, regime_result.regime)
                if not can_open:
                    logger.debug(f"  ❌ Position check: {reason}")
                    continue

                # Score threshold
                if final_score < AMR_MIN_SCORE:
                    logger.debug(f"  ❌ Score {final_score} < {AMR_MIN_SCORE}")
                    continue

                # Frequency check
                if not validate_entry_frequency(symbol, self.last_entry_time, 15):
                    logger.debug(f"  ❌ Entry cooldown active")
                    continue

                # ✅ SIGNAL ACCEPTED
                logger.info(
                    f"🟢 SIGNAL {symbol} {side} | score={final_score} rvol={rvol:.2f} "
                    f"regime={regime_result.regime} struct={regime_result.structure}"
                )

                # Open position
                await self.open_position(
                    symbol=symbol,
                    side=side,
                    entry_price=price,
                    atr=atr,
                    regime=regime_result.regime,
                    score=final_score,
                )

            except Exception as e:
                logger.error(f"Error scanning {symbol}: {e}", exc_info=False)

    async def monitor_positions(self):
        """Monitor open positions for exits"""
        for symbol in list(self.positions.keys()):
            try:
                candles = self.fetch_ohlcv(symbol, "5m", limit=100)
                if not candles or len(candles) < 10:
                    continue

                current_price = float(candles[-1][4])  # close
                exit_levels = self.exit_levels.get(symbol)

                if not exit_levels:
                    continue

                # Check TP
                tp_action = check_take_profit(current_price, exit_levels)
                if tp_action:
                    logger.info(f"💰 TP HIT {symbol}: {tp_action['reason']}")
                    # Partial close logic would go here
                    continue

                # Check SL
                if check_stop_loss(current_price, exit_levels):
                    logger.info(f"🛑 SL HIT {symbol}")
                    await self.close_position(symbol, "STOP_LOSS")
                    continue

                # Check time exit
                elapsed_min = (time.time() - exit_levels.entry_time) / 60
                if elapsed_min >= 100:
                    logger.info(f"⏱️ TIME EXIT {symbol} ({elapsed_min:.1f} min)")
                    await self.close_position(symbol, "TIME_EXIT")

            except Exception as e:
                logger.error(f"Error monitoring {symbol}: {e}")

    async def main_loop(self):
        """Main trading loop"""
        logger.info("=" * 70)
        logger.info("[AMR v3.3-final] 🚀 Standalone Bot Started")
        logger.info(f"  Mode: {'TESTNET' if USE_TESTNET else 'LIVE'}")
        logger.info(f"  Symbols: {len(AMR_SYMBOLS)}")
        logger.info(f"  Min Score: {AMR_MIN_SCORE}")
        logger.info(f"  Size: ${AMR_SIZE_USD} x{AMR_LEVERAGE}")
        logger.info(f"  Deposit: ${DEPOSIT_USD}")
        logger.info("=" * 70)

        try:
            while True:
                try:
                    await self.scan_signals()
                    await self.monitor_positions()
                    await asyncio.sleep(5)  # Scan every 5 seconds
                except KeyboardInterrupt:
                    logger.info("⏹️  Shutting down...")
                    break
                except Exception as e:
                    logger.error(f"Error in main loop: {e}")
                    await asyncio.sleep(10)

        except Exception as e:
            logger.error(f"Fatal error: {e}")
            sys.exit(1)

    async def run(self):
        """Start bot"""
        self.setup_exchange()
        await self.main_loop()


# ═══════════════════════════════════════════════════════════════════════════
#  ENTRY POINT
# ═══════════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    bot = AMRBot()
    try:
        asyncio.run(bot.run())
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
        sys.exit(0)
