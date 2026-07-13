#!/usr/bin/env python3
"""
ADAPTIVE MOMENTUM–REVERSION v3.3-final Bot
===========================================

Implements the complete v3.3-final trading strategy:
- Dual-level market regime detection (TREND/SIDEWAYS/NEUTRAL)
- Validated BOS/ChoCh entry signals
- Hierarchical scoring system (BASE +40 → score ≥70)
- Multi-level exit (TP1/TP2/TP3 + Time exit)
- Risk-scaled position management
- Equity filter and loss streak recovery

Layers on top of trading_bot_v8_3 similar to trading_bot_smc.py
"""

import importlib.util
import sys
import types
import os
from typing import Any, cast, Dict, List, Optional, Set, Tuple
import asyncio

import traceback
import signal
import gc
# import tracemalloc

# tracemalloc.start(10)
import time
import logging
import datetime
import datetime as _dt
import numpy as np
import json
import shutil
from asyncio import Semaphore
from amr_decision import (
    AccountSnapshot,
    AmrDecisionConfig,
    MarketSnapshot,
    build_amr_decision,
)

# ═══════════════════════════════════════════════════════════════════════════
#  LOAD BASE MODULE (v8.3)
# ═══════════════════════════════════════════════════════════════════════════

_base_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "trading_bot_v8_3.py")
_spec = importlib.util.spec_from_file_location("trading_bot_v8_3", _base_path)
if _spec is None or _spec.loader is None:
    raise ImportError(f"Failed to load base module from {_base_path}")

_base = cast(Any, importlib.util.module_from_spec(_spec))
_spec.loader.exec_module(_base)

from engine_context import EngineContext

_engine = EngineContext(_base)


# AMR V10 ARCHITECTURE INJECTION


# --- INLINED CLASSES ---
try:
    from regime_detector_v2 import RegimeDetector
    from exit_logic_v3 import ExitLevels
    from risk_manager_v3 import PositionManager, RiskManager
except ImportError as e:
    pass # Let the main bot handle import failures gracefully

class AmrBotContext:
    """Thread-safe context containing all state for AMR v10.
    Replaces 30+ global _amr_xxx variables from v9.
    """
    def __init__(self):
        # Dependencies / Managers
        self.position_manager = PositionManager()
        self.risk_manager = RiskManager(float(os.getenv("DEPOSIT_USD", "1000")))
        self.scoring_eng: Optional[Any] = None

        # Process State
        self.process_start_time = time.time()
        self.daily_reset_time = 0.0
        self.scan_counter = 0

        # Memory / Caches
        self.signal_cache: Dict[str, Dict] = {}
        self.regime_detectors: Dict[str, RegimeDetector] = {}
        self.toxic_symbol_cache: Set[str] = set()
        self.toxic_symbol_cache_ts = 0.0
        self.runtime_unsupported_symbols: Set[str] = set()
        self.persistent_cooldowns: Dict[str, Dict[str, Any]] = {}
        
        # Locks & Concurrency
        self.ws_restart_event: Optional[asyncio.Event] = None
        self.open_trade_lock = asyncio.Lock()
        self.scan_locks: Dict[str, Semaphore] = {}
        self.scanning: Dict[str, bool] = {}

        # Trade Tracking & Exit Levels
        self.exit_levels: Dict[str, ExitLevels] = {}
        self.last_entry_time: Dict[str, float] = {}
        self.trailing_sl: Dict[str, float] = {}
        self.trailing_activated: Dict[str, bool] = {}
        self.scale_out_done: Dict[str, bool] = {}
        self.trailing_gear_log_state: Dict[str, tuple] = {}
        
        # Position Info
        self.entry_price: Dict[str, float] = {}
        self.entry_atr: Dict[str, float] = {}
        self.entry_side: Dict[str, str] = {}
        self.entry_cvd: Dict[str, float] = {}
        self.prev_positions: Set[str] = set()
        self.open_position_rest_refresh_ts: Dict[str, float] = {}
        
        # Auditing & Logging Summaries
        self.block_log_summary: Dict[str, int] = {}
        self.block_log_last_flush = 0.0
        self.audit_mismatch_counts: Dict[str, int] = {}
        self.consecutive_symbol_losses: Dict[str, int] = {}
        self.audit_reconcile_ts = 0.0
        self.scan_reject_summary: Dict[str, int] = {}

    def get_scan_lock(self, symbol: str) -> Semaphore:
        if symbol not in self.scan_locks:
            self.scan_locks[symbol] = Semaphore(1)
        return self.scan_locks[symbol]

logger = logging.getLogger("bot")

class AmrScanner:
    def __init__(self, context: AmrBotContext, engine: Any):
        self.ctx = context
        self.engine = engine

    async def run_scan_loop(self, target_symbol: str = None):
        """
        v3.3-final signal scanner: regime detection + entry validation + scoring.
        target_symbol: if set, scan only that one symbol (WS candle-close path).
                       if None, scan all engine symbols (periodic polling path).
        """
        self.ctx.scan_counter += 1

        _daily_stats_reset()
        _sync_amr_daily_pnl_from_base()
        await _amr_monitor_positions()

        startup_age = time.time() - self.ctx.process_start_time
        if startup_age < AMR_STARTUP_NO_TRADE_SEC:
            if self.ctx.scan_counter % 12 == 0:
                logger.info(
                    "[AMR] Startup entry warmup %.0fs/%.0fs — monitoring only",
                    startup_age,
                    AMR_STARTUP_NO_TRADE_SEC,
                )
            return

        # --- MACRO NEWS FILTER ---
        news_allowed, news_reason = news_filter.is_trading_allowed()
        if not news_allowed:
            if self.ctx.scan_counter % 12 == 0:  # log every 1 minute assuming 5s scan
                logger.info("🛑 [NEWS BLOCK] Trading paused due to High Impact News: %s", news_reason)
            return
        # -------------------------

        if self.ctx.scan_counter % 60 == 0:
            logger.info(
                "[AMR] Scan #%s | Mode: TREND=%s ENTRY=5M | Symbols: %s",
                self.ctx.scan_counter,
                "15m" if AMR_REGIME_MODE_15M else "5m",
                len(self.engine.symbols)
            )

        # Каждые 30 сканов (~5 мин) — детальный режим по всем символам
        if self.ctx.scan_counter % 30 == 0:
            lines = []
            for _sym in self.engine.symbols:
                _c15 = _get_candles_15m(_sym)
                if len(_c15) >= 50:
                    _det = _get_detector(_sym, "15m")
                    _r = _det.detect(_c15)
                    lines.append(f"{_sym.split('/')[0]}={_r.regime}(adx={_r.adx:.0f})")
            if lines:
                logger.info("[AMR REGIME] %s", "  ".join(lines))
            open_pos = self.engine.position_symbols()
            daily_pnl = self.engine.daily_pnl
            logger.info(
                "[AMR STATUS] scan=%d positions=%s daily_pnl=%s",
                self.ctx.scan_counter,
                open_pos if open_pos else "none",
                f"{daily_pnl:.4f}" if daily_pnl is not None else "n/a",
            )
    
        # DEBUG: Log regime data every 300 scans with all symbols loaded
        if self.ctx.scan_counter % 300 == 0 and len(self.engine.symbols) > 3:  # Every 5 minutes after warmup
            for sym in self.engine.symbols[:5]:  # Check first 5 symbols
                c15 = _get_candles_15m(sym)
                if len(c15) >= 50:
                    detector = _get_detector(sym, "15m")
                    regime_result = detector.detect(c15)
                    logger.debug("[DEBUG] %s: regime=%s adx=%.1f bos=%s struct=%s",
                                 sym, regime_result.regime, regime_result.adx, regime_result.bos, regime_result.structure)  # FIX: debug+lazy-%

        _scan_passed_regime  = 0
        _scan_passed_score   = 0
        _scan_signals        = 0
        _scan_regime_summary: dict[str, int] = {}
        if target_symbol is None:
            self.ctx.scan_reject_summary = {}
    
        # DEBUG: Log number of symbols at start
        if self.ctx.scan_counter == 1:
            logger.debug("[DEBUG] SYMBOLS=%s len=%d", self.engine.symbols[:3], len(self.engine.symbols))  # FIX: debug+lazy-%

        _symbols_to_scan = [target_symbol] if target_symbol else self.engine.symbols
        for symbol in _symbols_to_scan:
            # ⚠️ CRITICAL: Prevent parallel scanning of same symbol
            # If this symbol is already being scanned (from WS callback or main loop),
            # skip to prevent log duplication and inconsistent state
            if self.ctx.scanning.get(symbol, False):
                continue
        
            self.ctx.scanning[symbol] = True
            try:
                regime = None
                adx = None
                structure = None
                side = None
                price = None
                atr = None
                rvol = None
                score_probe = None
                neutral_score_notes: List[str] = []

                _account_snapshot = AccountSnapshot(
                    daily_stop=_ctx.risk_manager.check_daily_stop(),
                    loss_pause=_ctx.risk_manager.is_in_loss_pause(),
                    daily_pnl=_ctx.risk_manager.risk_state.daily_pnl,
                )
                _decision = build_amr_decision(
                    symbol,
                    MarketSnapshot(
                        symbol=symbol,
                        has_position=self.engine.has_position(symbol),
                        loss_cooldown=(
                            symbol in _ctx.position_manager.loss_cooldowns
                            and time.time() < _ctx.position_manager.loss_cooldowns[symbol]
                        ),
                        blacklisted=_symbol_base(symbol) in _amr_blacklist(),
                    ),
                    _account_snapshot,
                    _amr_decision_config(),
                )
                if not _decision.proceed:
                    if _decision.reason == "daily_stop":
                        logger.warning(
                            "DAILY_STOP hit: %.2f USD loss (limit %.2f USD)",
                            _ctx.risk_manager.risk_state.daily_pnl,
                            _amr_daily_loss_limit_usd(),
                        )
                    _log_amr_check(symbol, "REJECT", _decision.reason)
                    continue

                # Get indicators
                d = self.engine.indicator(symbol)
                _decision = build_amr_decision(
                    symbol,
                    MarketSnapshot(symbol=symbol, indicators_available=bool(d)),
                    _account_snapshot,
                    _amr_decision_config(),
                )
                if not _decision.proceed:
                    _log_amr_check(symbol, "REJECT", _decision.reason)
                    continue

                # --- REGIME DETECTION (15m) ---
                _amr_refresh_base_indicator_from_ws(symbol, "15m")
                candles_15m = _get_candles_15m(symbol)
                _decision = build_amr_decision(
                    symbol,
                    MarketSnapshot(symbol=symbol, candles_15m_count=len(candles_15m)),
                    _account_snapshot,
                    _amr_decision_config(),
                )
                if not _decision.proceed:
                    _log_amr_check(symbol, "REJECT", _decision.reason)
                    continue
                detector = _get_detector(symbol, "15m")
                regime_result = detector.detect(candles_15m)

                regime = regime_result.regime
                adx = regime_result.adx
                structure = regime_result.structure
                bos = regime_result.bos
                choch = regime_result.choch
            
                # DEBUG: Log regime info on every symbol during early scans
                if self.ctx.scan_counter < 10:
                    logger.debug("[DEBUG-REGIME] %s: regime=%s adx=%.1f struct=%s NEUTRAL=%s ADXMIN=%s",
                                 symbol, regime, adx, structure, AMR_ALLOW_NEUTRAL_TEST, AMR_NEUTRAL_ADX_MIN)  # FIX: debug+lazy-%

                _decision = build_amr_decision(
                    symbol,
                    MarketSnapshot(
                        symbol=symbol,
                        regime=regime,
                        adx=adx,
                        structure=structure,
                    ),
                    _account_snapshot,
                    _amr_decision_config(),
                )
                if not _decision.proceed:
                    _log_amr_check(symbol, "REJECT", _decision.reason, regime, adx, structure)
                    continue

                # Passed regime filter
                _scan_passed_regime += 1
                _scan_regime_summary[regime] = _scan_regime_summary.get(regime, 0) + 1

                # --- ENTRY VALIDATION (5m) ---
                candles_5m = _get_candles_5m(symbol)
                _decision = build_amr_decision(
                    symbol,
                    MarketSnapshot(symbol=symbol, candles_5m_count=len(candles_5m)),
                    _account_snapshot,
                    _amr_decision_config(),
                )
                if not _decision.proceed:
                    _log_amr_check(symbol, "REJECT", _decision.reason, regime, adx, structure)
                    continue
                closes_5m = np.array([c["close"] for c in candles_5m])
                highs_5m = np.array([c["high"] for c in candles_5m])
                lows_5m = np.array([c["low"] for c in candles_5m])
                opens_5m = np.array([c["open"] for c in candles_5m])
                volumes_5m = np.array([c["volume"] for c in candles_5m])

                price = closes_5m[-1]
                atr = calculate_atr(highs_5m, lows_5m, closes_5m, period=14)
                ema20 = calculate_ema(closes_5m, 20)
                ema50 = calculate_ema(closes_5m, 50)
                rsi = calculate_rsi(closes_5m, 14)
                macd_line, macd_sig, macd_hist = calculate_macd(closes_5m)

                atr_pct = atr / price
                _decision = build_amr_decision(
                    symbol,
                    MarketSnapshot(symbol=symbol, price=price, atr_pct=atr_pct),
                    _account_snapshot,
                    _amr_decision_config(),
                )
                if not _decision.proceed:
                    _log_amr_check(symbol, "REJECT", _decision.reason, regime, adx, structure, side, price, atr_pct)
                    continue

                # RVOL calculation
                avg_vol = float(np.mean(volumes_5m[-20:]))
                current_vol = float(np.mean(volumes_5m[-3:]))  # PATCHED: было [-1] — одна свеча шумная, берём среднее 3 свечей
                rvol = _calculate_rvol(current_vol, avg_vol)
                try:
                    raw_base_rvol = float((d or {}).get("rvol") or 0.0)
                except Exception:
                    raw_base_rvol = 0.0
                try:
                    current_atr_zscore = float((d or {}).get("atr_zscore") or 0.0)
                except Exception:
                    current_atr_zscore = 0.0

                # --- ENTRY DELEGATION ---
                # We delegate entry validation completely to scoring_engine and entry_detector.
                entry_valid = True
                side = None
                bb_info = {"exited_upper": False, "exited_lower": False, "returned_inside": False}
                
                pa_sweep_long = int(bool((d.get("pa") or {}).get("sweep_long", False)))
                pa_sweep_short = int(bool((d.get("pa") or {}).get("sweep_short", False)))

                if regime in ("TREND_BULL", "STRONG_BULLISH"):
                    side = "LONG"
                elif regime in ("TREND_BEAR", "STRONG_BEARISH"):
                    side = "SHORT"
                elif regime == "SIDEWAYS":
                    bb_info = check_bb_exit_reentry(closes_5m, period=20, std_dev=2.0)
                    _candle_age_min = (time.time() % 300) / 60
                    if _candle_age_min < 2.0:
                        logger.debug(f"[AMR] {symbol} SIDEWAYS entry blocked: candle too young ({_candle_age_min:.1f} мин)")
                        entry_valid = False
                    else:
                        from regime_detector_v3 import calculate_bollinger_bands
                        upper, middle, lower = calculate_bollinger_bands(closes_5m, period=20, std_dev=2.0)
                        if (bb_info["exited_upper"] or bb_info["exited_lower"]) and bb_info["returned_inside"]:
                            if bb_info["exited_upper"] and price < upper and price > middle:
                                side = "SHORT"
                                logger.info("[AMR] %s SHORT via BB Fakeout in SIDEWAYS", symbol)
                            elif bb_info["exited_lower"] and price > lower and price < middle:
                                side = "LONG"
                                logger.info("[AMR] %s LONG via BB Fakeout in SIDEWAYS", symbol)
                        elif pa_sweep_long:
                            side = "LONG"
                            logger.info("[AMR] %s LONG via Liquidity Sweep in SIDEWAYS", symbol)
                        elif pa_sweep_short:
                            side = "SHORT"
                            logger.info("[AMR] %s SHORT via Liquidity Sweep in SIDEWAYS", symbol)
                        else:
                            entry_valid = False

                if regime == "NEUTRAL":
                    if AMR_RELAXED_ENTRY_TEST and pa_sweep_long:
                        side = "LONG"
                        entry_valid = True
                    elif AMR_RELAXED_ENTRY_TEST and pa_sweep_short:
                        side = "SHORT"
                        entry_valid = True
                    else:
                        entry_valid = False

                # Calculate probe score even for rejected entry so dashboard shows potential.
                side_probe = side if side else ("LONG" if ema20 >= ema50 else "SHORT")
                try:
                    probe_ctx = SignalContext(
                        regime=regime,
                        structure=structure,
                        side=side_probe,
                        price=price,
                        atr=atr,
                        adx=adx,
                        rvol=rvol,
                        ema20=ema20,
                        ema50=ema50,
                        rsi=rsi,
                        macd_hist=float(macd_hist),
                        bb_exited=bb_info.get("exited_upper") or bb_info.get("exited_lower"),
                        bb_inside=bb_info.get("returned_inside"),
                        bos=bos,
                        choch=choch,
                        bos_last_3_candles=bos,
                        breakout_or_retest=check_breakout_or_retest(closes_5m, highs_5m, lows_5m, ema20, side_probe, atr),
                        funding_rate=0.0,
                        oi_change=None,
                        llm_confidence=0.0,
                    )
                    score_probe = compute_entry_score(probe_ctx).total
                except Exception:
                    score_probe = None

                if not entry_valid or not side:
                    _log_amr_check(symbol, "REJECT", "entry_not_valid", regime, adx, structure, side, price, atr / price, rvol, None, score_probe)
                    continue

                # Counter-trend checks via profile allowed_sides
                _profile = _get_regime_profile(regime)
                if side not in _profile["allowed_sides"]:
                    logger.debug(f"[AMR] {symbol} {side} blocked in {regime} regime (not allowed by profile)")
                    _log_amr_check(symbol, "REJECT", "regime_side_blocked", regime, adx, structure, side, price, atr / price, rvol, None, score_probe)
                    continue

                # Фильтр tick_delta: не входить против импульса крупных игроков
                # Данные: LONG при delta<-0.2 → WR 19% (-5.6 USDT), SHORT при delta>+0.2 → симметрично
                _tick_delta = _amr_tick_delta(symbol, d)
                if side == "LONG" and _tick_delta < AMR_LONG_TICK_DELTA_MIN:
                    logger.debug(f"[AMR] {symbol} LONG blocked: tick_delta={_tick_delta:.3f} < {AMR_LONG_TICK_DELTA_MIN} (against sell pressure)")
                    _log_amr_check(symbol, "REJECT", f"tick_delta_contra(delta={_tick_delta:.2f})", regime, adx, structure, side, price, atr / price, rvol, None, score_probe)
                    continue
                if side == "SHORT" and _tick_delta > AMR_SHORT_TICK_DELTA_MAX:
                    logger.debug(f"[AMR] {symbol} SHORT blocked: tick_delta={_tick_delta:.3f} > {AMR_SHORT_TICK_DELTA_MAX} (against buy pressure)")
                    _log_amr_check(symbol, "REJECT", f"tick_delta_contra(delta={_tick_delta:.2f})", regime, adx, structure, side, price, atr / price, rvol, None, score_probe)
                    continue

                # Фильтр rsi_htf: не открывать LONG когда HTF перекуплен
                # Данные: LONG при rsi_htf>60 → WR 29%, -7.36 USDT (31 сделка)
                if AMR_BLOCK_SHORT_MICRO_BULL and side == "SHORT" and regime == "TREND_BEAR":
                    _macd_hist = float((d or {}).get("macd_hist") or 0.0)
                    _aggression = float((d or {}).get("aggression") or 0.0)
                    _micro_bull_tick = _tick_delta > AMR_SHORT_MICRO_BULL_TICK_MIN
                    _micro_bull_aggr = _aggression >= AMR_SHORT_MICRO_BULL_AGGRESSION_MIN
                    if _macd_hist > AMR_SHORT_MICRO_BULL_MACD_MIN and (_micro_bull_tick or _micro_bull_aggr):
                        _reason = (
                            f"short_micro_bull_momentum(delta={_tick_delta:.2f},"
                            f"macd={_macd_hist:.5f},aggr={_aggression:.2f})"
                        )
                        logger.debug("[AMR] %s SHORT blocked: %s", symbol, _reason)
                        _log_amr_check(symbol, "REJECT", _reason, regime, adx, structure, side, price, atr / price, rvol, None, score_probe)
                        continue

                _rsi_htf = _amr_htf_rsi(symbol, d)
                if AMR_VWAP_FILTER_ENABLED and side == "LONG" and _rsi_htf > AMR_RSI_HTF_MAX_LONG:
                    logger.debug(f"[AMR] {symbol} LONG blocked: rsi_htf={_rsi_htf:.1f} > {AMR_RSI_HTF_MAX_LONG} (HTF overbought)")
                    _log_amr_check(symbol, "REJECT", f"rsi_htf_overbought({_rsi_htf:.0f})", regime, adx, structure, side, price, atr / price, rvol, None, score_probe)
                    continue
                # Не открывать SHORT когда HTF перепродан
                # Данные: rsi_htf 40-60 → WR 47%, +9.67 USDT — торгуем только в нейтральной зоне
                if AMR_VWAP_FILTER_ENABLED and side == "SHORT" and _rsi_htf < AMR_RSI_HTF_MIN_SHORT:
                    logger.debug(f"[AMR] {symbol} SHORT blocked: rsi_htf={_rsi_htf:.1f} < {AMR_RSI_HTF_MIN_SHORT} (HTF oversold)")
                    _log_amr_check(symbol, "REJECT", f"rsi_htf_oversold({_rsi_htf:.0f})", regime, adx, structure, side, price, atr / price, rvol, None, score_probe)
                    continue

                # Фильтр VWAP: не открывать LONG выше VWAP (покупка на вершине)
                # Данные: LONG above_vwap=True → WR 38% -3.78, LONG above_vwap=False → WR 83% +1.54
                _above_vwap = bool(d.get("above_vwap", True)) if d else True
                _dist_vwap = _amr_signed_vwap_dist(d, price)
                if AMR_BLOCK_SHORT_VWAP_RECLAIM and side == "SHORT" and regime == "TREND_BEAR":
                    _rsi_local = float((d or {}).get("rsi") or 0.0)
                    _macd_hist = float((d or {}).get("macd_hist") or 0.0)
                    _reclaimed_vwap = _above_vwap and _dist_vwap > AMR_SHORT_RECLAIM_MIN_VWAP_DIST
                    _momentum_reclaimed = (
                        _macd_hist > AMR_SHORT_RECLAIM_MACD_MIN
                        and (_rsi_local > AMR_SHORT_RECLAIM_MIN_RSI or _rsi_htf > AMR_SHORT_RECLAIM_MIN_HTF_RSI)
                    )
                    if _reclaimed_vwap and _momentum_reclaimed:
                        _reason = (
                            f"short_vwap_reclaim_momentum(dist={_dist_vwap:.3f},"
                            f"rsi={_rsi_local:.1f},htf={_rsi_htf:.1f},macd={_macd_hist:.5f})"
                        )
                        logger.info("[AMR] %s SHORT blocked: %s", symbol, _reason)
                        _log_amr_check(symbol, "REJECT", _reason, regime, adx, structure, side, price, atr / price, rvol, None, score_probe)
                        continue
                if AMR_BLOCK_TREND_VWAP_CHASE and regime in ("TREND_BULL", "TREND_BEAR"):
                    if side == "LONG" and _dist_vwap > AMR_LONG_MAX_TREND_VWAP_DIST:
                        _reason = f"trend_long_vwap_chase(dist={_dist_vwap:.3f})"
                        logger.info(
                            "[AMR] %s LONG blocked: trend VWAP chase dist=%.3f > %.3f",
                            symbol,
                            _dist_vwap,
                            AMR_LONG_MAX_TREND_VWAP_DIST,
                        )
                        _log_amr_check(symbol, "REJECT", _reason, regime, adx, structure, side, price, atr / price, rvol, None, score_probe)
                        continue
                    if side == "SHORT" and _dist_vwap < -AMR_SHORT_MAX_TREND_VWAP_DIST:
                        _reason = f"trend_short_vwap_chase(dist={_dist_vwap:.3f})"
                        logger.info(
                            "[AMR] %s SHORT blocked: trend VWAP chase dist=%.3f < -%.3f",
                            symbol,
                            _dist_vwap,
                            AMR_SHORT_MAX_TREND_VWAP_DIST,
                        )
                        _log_amr_check(symbol, "REJECT", _reason, regime, adx, structure, side, price, atr / price, rvol, None, score_probe)
                        continue
                # VWAP фильтр — только для SIDEWAYS/NEUTRAL; в TREND_BULL price>VWAP это норма
                _vwap_should_block = regime not in ("TREND_BULL", "TREND_BEAR")
                if AMR_VWAP_FILTER_ENABLED and _vwap_should_block and side == "LONG" and _above_vwap:
                    logger.debug(f"[AMR] {symbol} LONG blocked: price above VWAP in {regime} (mean reversion filter)")
                    _log_amr_check(symbol, "REJECT", "long_above_vwap", regime, adx, structure, side, price, atr / price, rvol, None, score_probe)
                    continue

                # LONG-specific guard: avoid buying continuation after local momentum has already faded.
                # This is intentionally narrow: shorts are untouched, and healthy long momentum still passes.
                if (
                    AMR_BLOCK_FADED_LONG_MOMENTUM
                    and side == "LONG"
                    and regime == "TREND_BULL"
                    and float(macd_hist) < AMR_LONG_FADED_MACD_MAX
                    and float(rsi) < AMR_LONG_FADED_RSI_MAX
                ):
                    _reason = f"long_faded_momentum(rsi={rsi:.1f},macd={float(macd_hist):.6g})"
                    logger.info(
                        "[AMR] %s LONG blocked: faded momentum rsi=%.1f < %.1f macd=%.6g < %.6g",
                        symbol,
                        rsi,
                        AMR_LONG_FADED_RSI_MAX,
                        float(macd_hist),
                        AMR_LONG_FADED_MACD_MAX,
                    )
                    _log_amr_check(symbol, "REJECT", _reason, regime, adx, structure, side, price, atr / price, rvol, None, score_probe)
                    continue

                # Preserve entry-logic side before scoring can override it to None
                entry_side = side

                # --- SCORING ---
                # ── Path A: new ScoringEngine ────────────────────────────────
                if _HAS_SCORING_ENGINE and _ctx.scoring_eng is not None and regime != "NEUTRAL":
                    try:
                        score_result_new = _ctx.scoring_eng.score(
                            symbol        = symbol,
                            candles_5m    = candles_5m,
                            regime_result = regime_result,
                            funding_rate  = _get_funding_rate(symbol),
                            spread_pct    = _get_spread_pct(symbol),
                            tick_delta    = _amr_tick_delta(symbol, d),
                        )
                        side        = score_result_new.side.upper() if score_result_new.side else None
                        final_score = score_result_new.score
                        score_result = score_result_new       # for reasons logging
                    except Exception as _se:
                        logger.debug("[AMR] ScoringEngine error %s, fallback: %s", symbol, _se)
                        _HAS_SCORING_ENGINE_OK = False
                    else:
                        _HAS_SCORING_ENGINE_OK = True
                        # If new engine produces empty decision, fallback to legacy scoring
                        # to avoid all-symbol score=0 deadlock in relaxed test mode.
                        if side is None or final_score <= 0:
                            logger.debug(
                                "[AMR] ScoringEngine empty decision %s: side=%s score=%s -> legacy fallback",
                                symbol,
                                side,
                                final_score,
                            )
                            _HAS_SCORING_ENGINE_OK = False
                else:
                    _HAS_SCORING_ENGINE_OK = False

                if not _HAS_SCORING_ENGINE_OK:
                    # ── Path B: legacy signal_generator_v3 scoring ──────────
                    # Restore side from entry logic if ScoringEngine wiped it
                    if not side:
                        side = entry_side
                    bos_last_3 = bos
                    signal_ctx = SignalContext(
                        regime=regime,
                        structure=structure,
                        side=side,
                        price=price,
                        atr=atr,
                        adx=adx,
                        rvol=rvol,
                        ema20=ema20,
                        ema50=ema50,
                        rsi=rsi,
                        macd_hist=float(macd_hist),
                        bb_exited=bb_info.get("exited_upper") or bb_info.get("exited_lower"),
                        bb_inside=bb_info.get("returned_inside"),
                        bos=bos,
                        choch=choch,
                        bos_last_3_candles=bos_last_3,
                        breakout_or_retest=check_breakout_or_retest(closes_5m, highs_5m, lows_5m, ema20, side, atr),
                        funding_rate=0.0,
                        oi_change=None,
                        llm_confidence=0.0,
                    )
                    score_result = compute_entry_score(signal_ctx)
                    final_score  = score_result.total

                # In neutral test mode, legacy and new scorers may intentionally output 0.
                # Provide a meaningful quality score for ranking/telemetry.
                if regime == "NEUTRAL" and AMR_ALLOW_NEUTRAL_TEST and final_score <= 0:
                    final_score, neutral_score_notes = _compute_neutral_test_score(
                        adx=float(adx),
                        rvol=float(rvol),
                        atr_pct=float(atr / price) if price > 0 else 0.0,
                        macd_hist=float(macd_hist),
                        ema20=float(ema20),
                        ema50=float(ema50),
                        structure=str(structure),
                    )
                    if score_probe is None or score_probe <= 0:
                        score_probe = float(final_score)

                # --- TTL LAG MEASUREMENT (Prevents Survivorship Bias) ---
                _lag_ctx = _base.ttl_lag_cache.pop(symbol, None)
                if _lag_ctx and _lag_ctx.get("side") == side:
                    _lag_sec = time.time() - _lag_ctx["ts"]
                    _lag_price_diff = price - _lag_ctx["price"]
                    _lag_price_diff_atr = _lag_price_diff / atr if atr > 0 else 0.0
                    _status = "REENTRY_EVAL" if final_score >= 60 else "EXPIRED_NO_REENTRY"
                    logger.info(
                        "⏱️ [AMR TTL Lag] %s %s (%s). Lag: %.1fs, Price Delta: %.2f ATR (Raw Expiry: %.4f, Now: %.4f). Current Score: %s",
                        symbol, side, _status, _lag_sec, _lag_price_diff_atr, _lag_ctx["price"], price, final_score
                    )

                # --- ENTRY DETECTOR (replaces manual BOS/BB entry logic when available) ---
                _entry_signal = None
                if _HAS_ENTRY_DETECTOR and side:
                    try:
                        _score_proxy = _ScoreProxy(int(final_score), side)
                        _entry_signal = get_entry_signal(
                            symbol        = symbol,
                            candles_5m    = candles_5m,
                            regime_result = regime_result,
                            score_result  = _score_proxy,
                            funding_rate  = _get_funding_rate(symbol),
                        )
                        if not _entry_signal.valid:
                            # In neutral test mode we allow fallback path even if EntryDetector
                            # rejects purely because regime is NEUTRAL.
                            if (
                                AMR_ALLOW_NEUTRAL_TEST
                                and regime == "NEUTRAL"
                                and _entry_signal.reason == "regime:NEUTRAL"
                            ):
                                logger.debug(
                                    "[AMR] EntryDetector neutral reject bypassed for test mode: %s",
                                    symbol,
                                )
                            else:
                                _log_amr_check(symbol, "REJECT",
                                               f"entry_detector:{_entry_signal.reason}",
                                               regime, adx, structure, side, price,
                                               atr / price, rvol, final_score, score_probe)
                                continue
                        # Use precise values from EntryDetector
                        if _entry_signal.valid and _entry_signal.side:
                            side = _entry_signal.side.upper()
                            atr  = _entry_signal.atr
                            logger.debug("[AMR] EntryDetector: %s %s type=%s rr=%.2f pattern=%s",
                                         symbol, side, _entry_signal.entry_type,
                                         _entry_signal.rr, _entry_signal.candle_pattern or "none")
                    except Exception as _ed_err:
                        logger.warning(
                            "[AMR] %s %s blocked: EntryDetector error: %s",
                            symbol,
                            side,
                            _ed_err,
                        )
                        _log_amr_check(
                            symbol,
                            "REJECT",
                            f"entry_detector_error:{type(_ed_err).__name__}",
                            regime,
                            adx,
                            structure,
                            side,
                            price,
                            atr / price,
                            rvol,
                            final_score,
                            score_probe,
                        )
                        continue

                # Final side safety after ScoringEngine/EntryDetector adjustments.
                # --- OBI (Order Book Imbalance) Filter ---
                _obi_enabled = os.getenv("AMR_OBI_FILTER_ENABLED", "true").lower() == "true"
                if _obi_enabled:
                    _obi = getattr(_engine.base, "obi_cache", {}).get(symbol, 0.0)
                    _obi_long_min = float(os.getenv("AMR_OBI_LONG_MIN", "-0.4"))
                    _obi_short_max = float(os.getenv("AMR_OBI_SHORT_MAX", "0.4"))
                    if side == "LONG" and _obi < _obi_long_min:
                        _log_amr_check(symbol, "REJECT", f"obi_limit_long:{_obi:.2f}<{_obi_long_min:.2f}", regime, adx, structure, side, price, atr / price, rvol, final_score, score_probe)
                        continue
                    elif side == "SHORT" and _obi > _obi_short_max:
                        _log_amr_check(symbol, "REJECT", f"obi_limit_short:{_obi:.2f}>{_obi_short_max:.2f}", regime, adx, structure, side, price, atr / price, rvol, final_score, score_probe)
                        continue

                # --- CVD (Cumulative Volume Delta) Divergence & Exhaustion Filter ---
                _cvd_enabled = os.getenv("AMR_CVD_FILTER_ENABLED", "true").lower() == "true"
                if _cvd_enabled:
                    _cvd_div = _amr_detect_cvd_divergence(symbol, "5m", lookback=12)
                    if _cvd_div is not None:
                        if _cvd_div == "BULLISH":
                            if side == "LONG":
                                final_score = min(100, final_score + 10)
                                logger.info("[AMR CVD] %s LONG Bullish Divergence detected! Score boosted to %d", symbol, final_score)
                            else:
                                _log_amr_check(symbol, "REJECT", "cvd_absorption_short_blocked", regime, adx, structure, side, price, atr / price, rvol, final_score, score_probe)
                                continue
                        elif _cvd_div == "BEARISH":
                            if side == "SHORT":
                                final_score = min(100, final_score + 10)
                                logger.info("[AMR CVD] %s SHORT Bearish Divergence detected! Score boosted to %d", symbol, final_score)
                            else:
                                _log_amr_check(symbol, "REJECT", "cvd_absorption_long_blocked", regime, adx, structure, side, price, atr / price, rvol, final_score, score_probe)
                                continue

                # Final side safety: counter-trend checks based on profile allowed_sides
                _profile = _get_regime_profile(regime)
                if side not in _profile["allowed_sides"]:
                    _log_amr_check(symbol, "REJECT", "final_regime_side_blocked", regime, adx, structure, side, price, atr / price, rvol, final_score, score_probe)
                    continue
                if AMR_BLOCK_BEARISH_STRUCTURE_LONG and side == "LONG" and str(structure).upper() == "BEARISH":
                    _log_amr_check(symbol, "REJECT", "long_against_bearish_structure", regime, adx, structure, side, price, atr / price, rvol, final_score, score_probe)
                    continue

                # --- POSITION MANAGEMENT CHECK ---
                can_open, reason = _amr_can_open_position(symbol, side, regime)
                if not can_open:
                    _amr_log_blocked(symbol, side, str(reason))
                    _log_amr_check(symbol, "REJECT", f"position_block:{reason}", regime, adx, structure, side, price, atr / price, rvol, final_score, score_probe)
                    continue

                # --- REGIME-ADAPTIVE PROFILE thresholds ---
                _profile = _get_regime_profile(regime)
                _norm = _normalize_regime(regime)
                
                required_score = _profile["min_score"]
                if side == "LONG" and _norm == "TREND_BEAR":
                    required_score = _profile.get("min_score_long", required_score)
                elif side == "SHORT" and _norm == "TREND_BULL":
                    required_score = _profile.get("min_score_short", required_score)

                # Multi-Timeframe Alignment: scale required score to 90 if trend is against macro (1h) trend
                try:
                    _candles_1h = _get_candles_1h(symbol)
                    _regime_1h = _get_detector(symbol, "1h").detect(_candles_1h).regime
                    _norm_1h = _normalize_regime(_regime_1h)
                    if side == "LONG" and _norm_1h == "TREND_BEAR":
                        required_score = max(required_score, 90)
                        logger.info("[AMR macro] %s LONG is counter-trend to 1h macro BEARISH → tightening required score to 90", symbol)
                    elif side == "SHORT" and _norm_1h == "TREND_BULL":
                        required_score = max(required_score, 90)
                        logger.info("[AMR macro] %s SHORT is counter-trend to 1h macro BULLISH → tightening required score to 90", symbol)
                except Exception as _macro_e:
                    logger.debug("Failed to calculate 1h macro regime alignment for %s: %s", symbol, _macro_e)
                
                required_rvol = _profile["min_rvol"]
                
                # ADX threshold check from profile
                _min_adx_req = _profile.get("min_adx", 20.0)
                if adx < _min_adx_req:
                    _log_amr_check(symbol, "REJECT", f"regime_profile_adx:{adx:.1f}<{_min_adx_req:.0f}", regime, adx, structure, side, price, atr / price, rvol, final_score, score_probe)
                    continue
                recovery_mode = _amr_recovery_mode()

                if recovery_mode and side == "LONG":
                    quiet_relax = _amr_quiet_relax_active()
                    long_score_req = AMR_LONG_RECOVERY_MIN_SCORE - (AMR_QUIET_RELAX_SCORE_DELTA if quiet_relax else 0)
                    long_rvol_req = AMR_LONG_RECOVERY_RVOL_MIN - (AMR_QUIET_RELAX_RVOL_DELTA if quiet_relax else 0.0)
                    long_adx_req = AMR_LONG_RECOVERY_ADX_MIN - (AMR_QUIET_RELAX_ADX_DELTA if quiet_relax else 0.0)
                    required_score = max(required_score, long_score_req)
                    required_rvol = max(required_rvol, long_rvol_req)
                    if adx < long_adx_req:
                        _log_amr_check(symbol, "REJECT", f"recovery_long_adx:{adx:.1f}<{long_adx_req:.0f}", regime, adx, structure, side, price, atr / price, rvol, final_score, score_probe)
                        continue
                    hour_utc = _dt.datetime.now(_dt.timezone.utc).strftime("%H")
                    bad_hour_score_req = AMR_LONG_BAD_HOUR_MIN_SCORE - (AMR_QUIET_RELAX_SCORE_DELTA if quiet_relax else 0)
                    if hour_utc in _amr_csv_set(AMR_LONG_BAD_HOURS_UTC) and final_score < bad_hour_score_req:
                        _log_amr_check(symbol, "REJECT", f"recovery_long_bad_hour:{hour_utc}_score<{bad_hour_score_req}", regime, adx, structure, side, price, atr / price, rvol, final_score, score_probe)
                        continue
                elif recovery_mode and side == "SHORT":
                    required_score = max(required_score, AMR_SHORT_RECOVERY_MIN_SCORE)

                if _amr_symbol_is_toxic(symbol):
                    base_required_score = required_score
                    base_required_rvol = required_rvol
                    required_score = max(
                        required_score + AMR_TOXIC_SYMBOL_SCORE_BUMP,
                        AMR_TOXIC_SYMBOL_MIN_SCORE,
                    )
                    required_rvol = max(
                        required_rvol + AMR_TOXIC_SYMBOL_RVOL_BUMP,
                        AMR_TOXIC_SYMBOL_MIN_RVOL,
                    )
                    if adx < AMR_TOXIC_SYMBOL_MIN_ADX:
                        _reason = f"toxic_symbol_adx:{adx:.1f}<{AMR_TOXIC_SYMBOL_MIN_ADX:.0f}"
                        logger.info("[AMR TOXIC] %s %s blocked: %s", symbol, side, _reason)
                        _log_amr_check(
                            symbol,
                            "REJECT",
                            _reason,
                            regime,
                            adx,
                            structure,
                            side,
                            price,
                            atr / price,
                            rvol,
                            final_score,
                            score_probe,
                        )
                        continue
                    logger.info(
                        "[AMR TOXIC] %s %s tightened: score_req %.1f→%.1f rvol_req %.2f→%.2f",
                        symbol,
                        side,
                        base_required_score,
                        required_score,
                        base_required_rvol,
                        required_rvol,
                    )

                if final_score < required_score:
                    logger.debug(f"[AMR] {symbol} {side} score={final_score} < {AMR_MIN_SCORE}")
                    _log_amr_check(
                        symbol,
                        "REJECT",
                        f"score_too_low(req={required_score})",
                        regime,
                        adx,
                        structure,
                        side,
                        price,
                        atr / price,
                        rvol,
                        final_score,
                        score_probe,
                    )
                    continue

                if AMR_BLOCK_COUNTER_STRUCTURE and (
                    (side == "LONG" and structure == "BEARISH")
                    or (side == "SHORT" and structure == "BULLISH")
                ):
                    _reason = f"counter_structure_{structure.lower()}"
                    logger.info("[AMR] %s %s blocked: %s in %s", symbol, side, _reason, regime)
                    _log_amr_check(symbol, "REJECT", _reason, regime, adx, structure, side, price, atr / price, rvol, final_score, score_probe)
                    continue

                if AMR_FOMO_GUARD_ENABLED:
                    _dist_vwap = abs(_amr_signed_vwap_dist(d, price))
                    _above_vwap_now = bool((d or {}).get("above_vwap", False))
                    if side == "LONG" and rsi >= AMR_LONG_MAX_RSI and _above_vwap_now and _dist_vwap >= AMR_MAX_VWAP_DIST:
                        _reason = f"long_fomo_rsi_vwap(rsi={rsi:.1f},dist={_dist_vwap:.3f})"
                        logger.info("[AMR] %s LONG blocked: %s", symbol, _reason)
                        _log_amr_check(symbol, "REJECT", _reason, regime, adx, structure, side, price, atr / price, rvol, final_score, score_probe)
                        continue
                    if side == "SHORT" and rsi <= AMR_SHORT_MIN_RSI and not _above_vwap_now and _dist_vwap >= AMR_MAX_VWAP_DIST:
                        _reason = f"short_fomo_rsi_vwap(rsi={rsi:.1f},dist={_dist_vwap:.3f})"
                        logger.info("[AMR] %s SHORT blocked: %s", symbol, _reason)
                        _log_amr_check(symbol, "REJECT", _reason, regime, adx, structure, side, price, atr / price, rvol, final_score, score_probe)
                        continue

                # --- FREQUENCY CHECK ---
                if not validate_entry_frequency(symbol, _ctx.last_entry_time, AMR_ENTRY_COOLDOWN_MIN):
                    logger.info(f"[AMR] {symbol} in entry cooldown (last={_ctx.last_entry_time.get(symbol, 0):.0f})")
                    _log_amr_check(symbol, "REJECT", "entry_cooldown", regime, adx, structure, side, price, atr / price, rvol, final_score, score_probe)
                    continue

                # --- RVOL MINIMUM CHECK ---
                if rvol < required_rvol:
                    logger.debug(f"[AMR] {symbol} RVOL={rvol:.2f} < {AMR_RVOL_MIN}")
                    _log_amr_check(
                        symbol,
                        "REJECT",
                        f"rvol_too_low(req={required_rvol:.2f})",
                        regime,
                        adx,
                        structure,
                        side,
                        price,
                        atr / price,
                        rvol,
                        final_score,
                        score_probe,
                    )
                    continue

                entry_type_label = _entry_signal.entry_type if _entry_signal else "legacy"
                if entry_type_label == "continuation" and AMR_CONTINUATION_STRICT_MODE:
                    continuation_required_score = max(required_score, AMR_CONTINUATION_MIN_SCORE)
                    continuation_required_rvol = max(required_rvol, AMR_CONTINUATION_RVOL_MIN)
                    if AMR_DYNAMIC_UNIVERSE and AMR_DYNAMIC_NON_CORE_STRICT_MODE and not _amr_is_core_symbol(symbol):
                        continuation_required_score = max(continuation_required_score, AMR_NON_CORE_MIN_SCORE)
                        continuation_required_rvol = max(continuation_required_rvol, AMR_NON_CORE_RVOL_MIN)
                    continuation_structure_ok = (
                        (side == "LONG" and str(structure).upper() == "BULLISH")
                        or (side == "SHORT" and str(structure).upper() == "BEARISH")
                    )
                    if not continuation_structure_ok:
                        _log_amr_check(
                            symbol,
                            "REJECT",
                            f"continuation_structure_not_aligned({structure})",
                            regime,
                            adx,
                            structure,
                            side,
                            price,
                            atr / price,
                            rvol,
                            final_score,
                            score_probe,
                        )
                        continue
                    if final_score < continuation_required_score:
                        _log_amr_check(
                            symbol,
                            "REJECT",
                            f"continuation_score_too_low(req={continuation_required_score})",
                            regime,
                            adx,
                            structure,
                            side,
                            price,
                            atr / price,
                            rvol,
                            final_score,
                            score_probe,
                        )
                        continue
                    if rvol < continuation_required_rvol:
                        _log_amr_check(
                            symbol,
                            "REJECT",
                            f"continuation_rvol_too_low(req={continuation_required_rvol:.2f})",
                            regime,
                            adx,
                            structure,
                            side,
                            price,
                            atr / price,
                            rvol,
                            final_score,
                            score_probe,
                        )
                        continue
                    if raw_base_rvol <= 0.0:
                        _log_amr_check(
                            symbol,
                            "REJECT",
                            "continuation_raw_rvol_missing",
                            regime,
                            adx,
                            structure,
                            side,
                            price,
                            atr / price,
                            rvol,
                            final_score,
                            score_probe,
                        )
                        continue
                    if raw_base_rvol < AMR_CONTINUATION_RAW_RVOL_MIN:
                        _log_amr_check(
                            symbol,
                            "REJECT",
                            f"continuation_raw_rvol_too_low(raw={raw_base_rvol:.2f},req={AMR_CONTINUATION_RAW_RVOL_MIN:.2f})",
                            regime,
                            adx,
                            structure,
                            side,
                            price,
                            atr / price,
                            rvol,
                            final_score,
                            score_probe,
                        )
                        continue
                    if current_atr_zscore < AMR_CONTINUATION_ATR_ZSCORE_MIN:
                        _log_amr_check(
                            symbol,
                            "REJECT",
                            f"continuation_atr_zscore_too_low(z={current_atr_zscore:.2f},req={AMR_CONTINUATION_ATR_ZSCORE_MIN:.2f})",
                            regime,
                            adx,
                            structure,
                            side,
                            price,
                            atr / price,
                            rvol,
                            final_score,
                            score_probe,
                        )
                        continue
                if entry_type_label == "legacy":
                    if AMR_LEGACY_STRICT_MODE:
                        legacy_required_score = max(AMR_LEGACY_MIN_SCORE, AMR_LEGACY_STRICT_MIN_SCORE)
                        legacy_required_rvol = max(AMR_LEGACY_RVOL_MIN, AMR_LEGACY_STRICT_RVOL_MIN)
                        if AMR_DYNAMIC_UNIVERSE and AMR_DYNAMIC_NON_CORE_STRICT_MODE and not _amr_is_core_symbol(symbol):
                            legacy_required_score = max(legacy_required_score, AMR_NON_CORE_MIN_SCORE)
                            legacy_required_rvol = max(legacy_required_rvol, AMR_NON_CORE_RVOL_MIN)
                        structure_ok = (
                            (side == "LONG" and str(structure).upper() == "BULLISH")
                            or (side == "SHORT" and str(structure).upper() == "BEARISH")
                        )
                        if not structure_ok:
                            _log_amr_check(
                                symbol,
                                "REJECT",
                                f"legacy_structure_not_aligned({structure})",
                                regime,
                                adx,
                                structure,
                                side,
                                price,
                                atr / price,
                                rvol,
                                final_score,
                                score_probe,
                            )
                            continue
                        if adx < AMR_LEGACY_STRICT_ADX_MIN:
                            _log_amr_check(
                                symbol,
                                "REJECT",
                                f"legacy_adx_too_low(req={AMR_LEGACY_STRICT_ADX_MIN:.0f})",
                                regime,
                                adx,
                                structure,
                                side,
                                price,
                                atr / price,
                                rvol,
                                final_score,
                                score_probe,
                            )
                            continue
                        if final_score < legacy_required_score:
                            _log_amr_check(
                                symbol,
                                "REJECT",
                                f"legacy_strict_score_too_low(req={legacy_required_score})",
                                regime,
                                adx,
                                structure,
                                side,
                                price,
                                atr / price,
                                rvol,
                                final_score,
                                score_probe,
                            )
                            continue
                        if rvol < legacy_required_rvol:
                            _log_amr_check(
                                symbol,
                                "REJECT",
                                f"legacy_strict_rvol_too_low(req={legacy_required_rvol:.2f})",
                                regime,
                                adx,
                                structure,
                                side,
                                price,
                                atr / price,
                                rvol,
                                final_score,
                                score_probe,
                            )
                            continue
                    if final_score < AMR_LEGACY_MIN_SCORE:
                        _log_amr_check(
                            symbol,
                            "REJECT",
                            f"legacy_score_too_low(req={AMR_LEGACY_MIN_SCORE})",
                            regime,
                            adx,
                            structure,
                            side,
                            price,
                            atr / price,
                            rvol,
                            final_score,
                            score_probe,
                        )
                        continue
                    if rvol < AMR_LEGACY_RVOL_MIN:
                        _log_amr_check(
                            symbol,
                            "REJECT",
                            f"legacy_rvol_too_low(req={AMR_LEGACY_RVOL_MIN:.2f})",
                            regime,
                            adx,
                            structure,
                            side,
                            price,
                            atr / price,
                            rvol,
                            final_score,
                            score_probe,
                        )
                        continue

                if _entry_signal is not None and _entry_signal.valid:
                    _signal_entry_price = float(getattr(_entry_signal, "entry_price", 0.0) or price or 0.0)
                    _live_entry_price, _live_entry_age = _amr_live_mark_price(symbol)
                    if _live_entry_price <= 0.0 or (
                        _live_entry_age is not None and _live_entry_age > AMR_ENTRY_MARK_MAX_AGE_SEC
                    ):
                        _live_entry_price = float(price or 0.0)
                    _signal_deviation_pct = _amr_adverse_entry_deviation(side, _signal_entry_price, _live_entry_price) * 100.0
                    if (
                        AMR_MAX_ADVERSE_SIGNAL_DEVIATION_PCT > 0
                        and _signal_deviation_pct > AMR_MAX_ADVERSE_SIGNAL_DEVIATION_PCT
                    ):
                        logger.warning(
                            "[AMR] %s %s blocked: live price chased signal %.2f%% > %.2f%% signal=%.6f live=%.6f age=%s",
                            symbol,
                            side,
                            _signal_deviation_pct,
                            AMR_MAX_ADVERSE_SIGNAL_DEVIATION_PCT,
                            _signal_entry_price,
                            _live_entry_price,
                            "missing" if _live_entry_age is None else f"{_live_entry_age:.1f}s",
                        )
                        _apply_amr_symbol_cooldown(
                            symbol,
                            AMR_SLIPPAGE_COOLDOWN_MIN * 60,
                            "entry_signal_chased",
                        )
                        _log_amr_check(
                            symbol,
                            "REJECT",
                            f"entry_signal_chased({_signal_deviation_pct:.2f}%)",
                            regime,
                            adx,
                            structure,
                            side,
                            price,
                            atr / price,
                            rvol,
                            final_score,
                            score_probe,
                        )
                        _amr_lifecycle(
                            "BLOCKED",
                            symbol,
                            side,
                            reason="entry_signal_chased",
                            signal_price=round(_signal_entry_price, 8),
                            live_price=round(_live_entry_price, 8),
                            deviation_pct=round(_signal_deviation_pct, 4),
                            score=final_score,
                        )
                        continue

                # ═══════════════════════════════════════════════════════════════
                #  SIGNAL ACCEPTED — PREPARE TRADE
                # ═══════════════════════════════════════════════════════════════

                _reasons_preview = list(getattr(score_result, "reasons", [])[:3])
                if not _reasons_preview and neutral_score_notes:
                    _reasons_preview = neutral_score_notes[:3]

                logger.info(
                    f"🟡 [AMR CANDIDATE] {symbol} {side} | score={final_score} rvol={rvol:.2f} "
                    f"regime={regime} struct={structure} | Reasons: {', '.join(_reasons_preview)}"
                )
                _amr_lifecycle(
                    "CANDIDATE",
                    symbol,
                    side,
                    score=final_score,
                    rvol=float(rvol),
                    adx=float(adx),
                    regime=regime,
                    entry_type=entry_type_label,
                )
                # Log details about the active regime profile for this signal
                _profile = _get_regime_profile(regime)
                _norm = _normalize_regime(regime)
                try:
                    _candles_1h = _get_candles_1h(symbol)
                    _regime_1h = _get_detector(symbol, "1h").last_regime
                except Exception:
                    _regime_1h = "UNKNOWN"
                logger.info(
                    "[AMR REGIME_PROFILE] %s %s | Regime 15m: %s | Regime 1h: %s | Score: %s (req: %s) | RVOL: %.2f (req: %.2f) | MaxPos: %s | Trailing ATR Mult: %.2f",
                    symbol, side, regime, _regime_1h, final_score, required_score, rvol, required_rvol, _profile["max_positions"], _profile["trailing_atr_mult"]
                )

                _log_amr_check(symbol, "CANDIDATE", "amr_filters_passed", regime, adx, structure, side, price, atr / price, rvol, final_score, score_probe)

                # Calculate risk using regime profile multiplier
                risk_pct = _ctx.risk_manager.get_risk_per_trade(final_score, _ctx.risk_manager.risk_state.recent_win_rate)
                risk_pct = risk_pct * _profile.get("risk_pct_mult", 1.0)
                risk_usd = _ctx.risk_manager.deposit_usd * risk_pct

                # Size reduction for high ATR
                size_multiplier = 1.0 * _profile.get("size_mult", 1.0)
                if atr / price > AMR_ATR_MAX_PCT:
                    size_multiplier = size_multiplier * 0.6

                # Size reduction for very quiet market (atr_zscore < -1)
                # Данные: тихий рынок → маленький PnL, высокий риск шумовых стопов
                _sz_atr_zscore = float((d.get("atr_zscore") or 0.0) if d else 0.0)
                if _sz_atr_zscore < -1.0:
                    size_multiplier = min(size_multiplier, 0.5 * _profile.get("size_mult", 1.0))
                    logger.debug(f"[AMR SIZE] {symbol} quiet market atr_zscore={_sz_atr_zscore:.2f} → size_mult=0.5")
                if recovery_mode and side == "LONG":
                    size_multiplier = min(size_multiplier, AMR_RECOVERY_LONG_SIZE_MULT)
                    logger.debug("[AMR SIZE] %s recovery LONG size_mult=%.2f", symbol, size_multiplier)

                leverage = AMR_LEVERAGE

                # --- EXIT LEVELS ---
                # Prefer values from EntryDetector (more precise TP/SL from strategy)
                if _entry_signal is not None and _entry_signal.valid:
                    exit_levels = calculate_exit_levels(
                        entry_price=_entry_signal.entry_price,
                        atr=_entry_signal.atr,
                        side=side,
                        regime=regime,
                        swing_low=regime_result.prev_swing_low if regime_result else None,
                        swing_high=regime_result.prev_swing_high if regime_result else None,
                    )
                    # Override TP levels with EntryDetector's precise values
                    exit_levels.tp1 = _entry_signal.tp1
                    exit_levels.tp2 = _entry_signal.tp2
                    if _entry_signal.tp3_trail:
                        exit_levels.tp3 = _entry_signal.tp3_trail
                    exit_levels.initial_sl = _entry_signal.sl
                    price = _entry_signal.entry_price   # use limit entry price
                else:
                    swing_low = regime_result.prev_swing_low if regime_result else None
                    swing_high = regime_result.prev_swing_high if regime_result else None
                    exit_levels = calculate_exit_levels(
                        entry_price=price,
                        atr=atr,
                        side=side,
                        regime=regime,
                        swing_low=swing_low,
                        swing_high=swing_high,
                    )
                exit_levels.position_id = f"{symbol}:{int(time.time())}"

                # Risk-aware margin sizing:
                # risk_usd is allowed loss; trade_usd is margin. Convert through stop_pct and leverage.
                _entry_for_risk = float(price or 0.0)
                _sl_for_risk = float(exit_levels.initial_sl or 0.0)
                _stop_pct = (
                    abs(_entry_for_risk - _sl_for_risk) / _entry_for_risk
                    if _entry_for_risk > 0 and _sl_for_risk > 0
                    else 0.0
                )
                _risk_sized_margin = 0.0
                if risk_usd > 0 and _stop_pct > 0 and leverage > 0:
                    _risk_notional = risk_usd / _stop_pct
                    _risk_sized_margin = _risk_notional / leverage
                _risk_sizing_enabled = os.getenv("AMR_RISK_SIZING_ENABLED", "true").lower() == "true"
                if _risk_sizing_enabled:
                    trade_usd = max(AMR_SIZE_USD_BASE, _risk_sized_margin or 0.0) * size_multiplier
                else:
                    trade_usd = AMR_SIZE_USD_BASE * size_multiplier

                _trade_usd_cap = float(getattr(_base, "TRADE_USD_MAX", trade_usd) or trade_usd)
                _prod_notional_cap = float(getattr(_base, "PROD_MAX_POSITION_NOTIONAL_USD", 0.0) or 0.0)
                if _prod_notional_cap > 0 and leverage > 0:
                    _trade_usd_cap = min(_trade_usd_cap, _prod_notional_cap / leverage)
                trade_usd = max(float(getattr(_base, "AMR_TRADE_USD_MIN", 0.0) or 0.0), min(_trade_usd_cap, trade_usd))

                logger.debug(
                    "[AMR SIZE] %s %s score=%s risk_pct=%.4f risk_usd=%.4f stop_pct=%.4f "
                    "risk_margin=%.4f size_mult=%.2f trade_usd=%.4f cap=%.4f",
                    symbol,
                    side,
                    final_score,
                    risk_pct,
                    risk_usd,
                    _stop_pct,
                    _risk_sized_margin,
                    size_multiplier,
                    trade_usd,
                    _trade_usd_cap,
                )

                # Store exit levels for later tracking
                _ctx.exit_levels[symbol] = exit_levels
                _ctx.last_entry_time[symbol] = time.time()

                # Record this signal
                _log_signal_info(symbol, {
                    "side": side,
                    "score": final_score,
                    "regime": regime,
                    "structure": structure,
                    "entry_price": price,
                    "entry_type": entry_type_label,
                    "atr": atr,
                    "tp1": round(exit_levels.tp1, 4),
                    "tp2": round(exit_levels.tp2, 4),
                    "tp3": round(exit_levels.tp3, 4),
                    "sl": round(exit_levels.initial_sl, 4),
                })

                # --- OPEN TRADE via base module ---
                _opened = False
                _last_open_error = None
                _keep_failure_cooldown = False
                _amr_rvol_for_base = round(float(rvol), 4)
                _base_strategy_context = {
                    "strategy": "AMR",
                    "strategy_version": AMR_STRATEGY_VERSION,
                    "regime": _amr_to_base_regime(regime),
                    "trade_usd": trade_usd,
                    "leverage": AMR_LEVERAGE,
                    "amr_rvol": _amr_rvol_for_base,
                    "risk_pct": float(risk_pct),
                    "risk_usd": float(risk_usd),
                    "stop_pct": float(_stop_pct),
                    "swing_low": float(regime_result.prev_swing_low) if regime_result and regime_result.prev_swing_low else None,
                    "swing_high": float(regime_result.prev_swing_high) if regime_result and regime_result.prev_swing_high else None,
                    "filters": {
                        "strategy": "AMR",
                        "strategy_version": AMR_STRATEGY_VERSION,
                        "amr_regime": regime,
                        "amr_structure": structure,
                        "amr_score": final_score,
                        "amr_rvol": _amr_rvol_for_base,
                        "amr_adx": round(float(adx), 4),
                        "amr_recovery_mode": recovery_mode,
                        "amr_quiet_relax": _amr_quiet_relax_active(),
                        "amr_entry_type": entry_type_label,
                        "amr_risk_pct": round(float(risk_pct), 6),
                        "amr_risk_usd": round(float(risk_usd), 4),
                        "amr_stop_pct": round(float(_stop_pct), 6),
                        "amr_risk_sized_margin": round(float(_risk_sized_margin), 4),
                        "amr_size_multiplier": round(float(size_multiplier), 4),
                        "amr_trade_usd": round(float(trade_usd), 4),
                        "amr_trade_usd_cap": round(float(_trade_usd_cap), 4),
                    },
                    "features": {
                        "strategy": "AMR",
                        "strategy_version": AMR_STRATEGY_VERSION,
                        "amr_regime": regime,
                        "amr_structure": structure,
                        "amr_entry_type": entry_type_label,
                        "amr_recovery_mode": recovery_mode,
                        "amr_quiet_relax": _amr_quiet_relax_active(),
                        "amr_rvol": _amr_rvol_for_base,
                        "amr_risk_pct": round(float(risk_pct), 6),
                        "amr_risk_usd": round(float(risk_usd), 4),
                        "amr_stop_pct": round(float(_stop_pct), 6),
                        "amr_risk_sized_margin": round(float(_risk_sized_margin), 4),
                        "amr_size_multiplier": round(float(size_multiplier), 4),
                        "amr_trade_usd": round(float(trade_usd), 4),
                        "amr_trade_usd_cap": round(float(_trade_usd_cap), 4),
                    },
                }
                if os.getenv("AMR_SYNC_BASE_RVOL", "true").lower() in ("1", "true", "yes", "on"):
                    try:
                        _base_ind = self.engine.indicator(symbol)
                        if isinstance(_base_ind, dict):
                            _old_base_rvol = float(_base_ind.get("rvol") or 0.0)
                            _synced_base_rvol = _amr_rvol_for_base
                            if _old_base_rvol > 0.0 and AMR_RVOL_SYNC_MAX_LIFT >= 0.0:
                                _synced_base_rvol = min(
                                    _amr_rvol_for_base,
                                    _old_base_rvol + AMR_RVOL_SYNC_MAX_LIFT,
                                )
                            _base_ind["base_rvol_before_amr_sync"] = _old_base_rvol
                            _base_ind["rvol"] = _synced_base_rvol
                            _base_ind["amr_rvol"] = _amr_rvol_for_base
                            _base_ind["amr_synced_rvol"] = _synced_base_rvol
                            if abs(_old_base_rvol - _synced_base_rvol) >= float(os.getenv("AMR_RVOL_SYNC_LOG_DELTA", "0.20")):
                                logger.info(
                                    "[AMR RVOL SYNC] %s base_indicator_rvol=%.2f -> synced_rvol=%.2f amr_rvol=%.2f before open_trade",
                                    symbol,
                                    _old_base_rvol,
                                    _synced_base_rvol,
                                    _amr_rvol_for_base,
                                )
                    except Exception:
                        logger.debug("[AMR RVOL SYNC] failed for %s", symbol, exc_info=True)
                for _retry in range(2):
                    try:
                        # Base open_trade is serialized to avoid duplicate opens for same AMR signal.
                        async with _ctx.open_trade_lock:
                            _open_result = await self.engine.open_trade(
                                symbol=symbol,
                                side=side,
                                # AMR has already gated quality via score + entry detector.
                                # Pass base_conf=1.0 to bypass the legacy WR-based confidence
                                # gate in v8_3 which would block entries when WR50 is low.
                                base_conf=1.0,
                                regime_mult=1.0,
                                entry_score=final_score,
                                strategy_context=_base_strategy_context,
                            )
                        if _open_result is None or isinstance(_open_result, str):
                            _skip_reason = _open_result or "base_filter_blocked"
                            _last_open_error = _skip_reason
                            if isinstance(_skip_reason, str) and _skip_reason.startswith("entry_exec_guard:"):
                                _keep_failure_cooldown = True
                                _apply_amr_symbol_cooldown(
                                    symbol,
                                    max(30.0, AMR_EXECUTION_GUARD_COOLDOWN_SEC),
                                    "entry_exec_guard",
                                )
                            elif isinstance(_skip_reason, str) and _skip_reason.startswith(("open_error:", "bracket_failed")):
                                _keep_failure_cooldown = True
                                if "-4411" in _skip_reason or "TradFi-Perps" in _skip_reason:
                                    _amr_mark_unsupported_symbol(symbol, _skip_reason)
                                else:
                                    _apply_amr_symbol_cooldown(
                                        symbol,
                                        max(60.0, AMR_OPEN_ERROR_COOLDOWN_MIN * 60),
                                        "open_error",
                                    )
                            logger.info(f"🚫 [AMR] open_trade skipped {symbol}: {_skip_reason}")
                            _amr_lifecycle("BLOCKED", symbol, side, reason=_skip_reason, score=final_score)
                        else:
                            # Use ACTUAL fill price from positions dict, not signal price
                            _pos = self.engine.get_position(symbol) or {}
                            if (
                                not isinstance(_pos, dict)
                                or float(_pos.get("entry_price") or 0.0) <= 0.0
                                or float(_pos.get("amount") or 0.0) <= 0.0
                            ):
                                _last_open_error = "no_confirmed_position_after_open"
                                _keep_failure_cooldown = True
                                _apply_amr_symbol_cooldown(
                                    symbol,
                                    max(60.0, AMR_OPEN_ERROR_COOLDOWN_MIN * 60),
                                    "open_not_confirmed",
                                )
                                logger.error("[AMR] %s open_trade returned success but no confirmed local position", symbol)
                                _amr_lifecycle("BLOCKED", symbol, side, reason=_last_open_error, score=final_score)
                                break
                            _fill_price = _pos.get("entry_price") or price
                            _entry_ref_price = float(_pos.get("_entry_ref_price") or price)
                            _signal_entry_price = float(price or 0.0)
                            _ref_slip_pct = _amr_adverse_entry_deviation(side, _entry_ref_price, _fill_price)
                            _signal_slip_pct = _amr_adverse_entry_deviation(side, _signal_entry_price, _fill_price)
                            _slip_pct = max(_ref_slip_pct, _signal_slip_pct)
                            if _slip_pct > 0.001:
                                logger.warning(
                                    "[AMR] %s adverse slippage %.2f%%: signal=%.4f ref=%.4f fill=%.4f signal_slip=%.2f%% ref_slip=%.2f%%",
                                    symbol,
                                    _slip_pct * 100,
                                    price,
                                    _entry_ref_price,
                                    _fill_price,
                                    _signal_slip_pct * 100,
                                    _ref_slip_pct * 100,
                                )
                            _max_slip_pct = max(0.0, AMR_MAX_ENTRY_SLIPPAGE_PCT) / 100.0
                            if _max_slip_pct > 0 and _slip_pct > _max_slip_pct:
                                logger.error(
                                    "[AMR] %s entry slippage guard: %.2f%% > %.2f%%, closing bad fill",
                                    symbol,
                                    _slip_pct * 100,
                                    AMR_MAX_ENTRY_SLIPPAGE_PCT,
                                )
                                _apply_amr_symbol_cooldown(
                                    symbol,
                                    AMR_SLIPPAGE_COOLDOWN_MIN * 60,
                                    "entry_slippage_guard",
                                )
                                if isinstance(_pos, dict):
                                    _pos["_amr_slippage_guard"] = True
                                    self.engine.set_position(symbol, _pos)
                                    self.engine.save_positions()
                                await self.engine.close_trade(symbol, reason="entry_slippage_guard")
                                drop_local = getattr(self.engine.base, "drop_local_position_state", None)
                                if callable(drop_local):
                                    drop_local(symbol, "entry_slippage_guard")
                                _ctx.exit_levels.pop(symbol, None)
                                _ctx.entry_price.pop(symbol, None)
                                _ctx.entry_atr.pop(symbol, None)
                                _ctx.entry_side.pop(symbol, None)
                                _ctx.trailing_sl.pop(symbol, None)
                                _ctx.trailing_activated.pop(symbol, None)
                                _ctx.prev_positions.discard(symbol)
                                _amr_lifecycle(
                                    "CLOSED",
                                    symbol,
                                    side,
                                    reason="entry_slippage_guard",
                                    signal_price=float(price),
                                    reference_price=float(_entry_ref_price),
                                    fill_price=float(_fill_price),
                                    slippage_pct=round(_slip_pct * 100, 4),
                                    score=final_score,
                                )
                                _opened = True
                                break
                            # Base v8.3 owns actual exchange brackets. AMR mirrors those levels,
                            # never overwrites the live position with pre-open estimates.
                            _actual_sl = float(_pos.get("sl") or 0.0)
                            _actual_tp = float(_pos.get("tp") or 0.0)
                            if _actual_sl <= 0.0 or _actual_tp <= 0.0:
                                _last_open_error = "invalid_bracket_state_after_open"
                                _keep_failure_cooldown = True
                                logger.error(
                                    "[AMR] %s invalid bracket state after open: sl=%.6f tp=%.6f; requesting close",
                                    symbol,
                                    _actual_sl,
                                    _actual_tp,
                                )
                                _apply_amr_symbol_cooldown(
                                    symbol,
                                    max(60.0, AMR_OPEN_ERROR_COOLDOWN_MIN * 60),
                                    "invalid_bracket_state",
                                )
                                await self.engine.close_trade(symbol, reason="invalid_bracket_state")
                                break
                            if symbol in _ctx.exit_levels:
                                _el = _ctx.exit_levels[symbol]
                                _el.entry_price = float(_fill_price)
                                if _actual_sl > 0:
                                    _el.initial_sl = _actual_sl
                                    _el.current_sl = _actual_sl
                                if _actual_tp > 0:
                                    _el.tp1 = _actual_tp
                                logger.info(
                                    "[AMR] %s exit levels synced from base: sl=%.4f tp=%.4f",
                                    symbol, _actual_sl, _actual_tp,
                                )
                                _amr_lifecycle(
                                    "PROTECTED",
                                    symbol,
                                    side,
                                    entry=float(_fill_price),
                                    sl=_actual_sl,
                                    tp=_actual_tp,
                                )
                            _actual_amount = float(_pos.get("amount") or 0.0)
                            _actual_leverage = int(float(_pos.get("leverage") or AMR_LEVERAGE or leverage or 1))
                            _actual_notional = float(_pos.get("size_usd") or (_fill_price * _actual_amount))
                            _actual_margin_usd = _actual_notional / max(_actual_leverage, 1)
                            _is_pending = _pos.get("_status") == "PENDING_LIMIT"
                            if _is_pending:
                                logger.info(
                                    "🕒 [AMR] Pullback Limit placed: %s %s @ %.4f (signal=%.4f) margin=$%.2fx%d notional=$%.2f amount=%.6f",
                                    symbol, side, _fill_price, price,
                                    _actual_margin_usd, _actual_leverage, _actual_notional, _actual_amount,
                                )
                            else:
                                logger.info(
                                    "✅ [AMR] Trade opened: %s %s @ %.4f (signal=%.4f) margin=$%.2fx%d notional=$%.2f amount=%.6f",
                                    symbol, side, _fill_price, price,
                                    _actual_margin_usd, _actual_leverage, _actual_notional, _actual_amount,
                                )
                            _amr_lifecycle(
                                "PENDING_LIMIT" if _is_pending else "OPENED",
                                symbol,
                                side,
                                entry=float(_fill_price),
                                signal_price=float(price),
                                margin_usd=round(float(_actual_margin_usd), 4),
                                notional_usd=round(float(_actual_notional), 4),
                                amount=round(float(_actual_amount), 8),
                                requested_usd=float(trade_usd),
                                leverage=_actual_leverage,
                                score=final_score,
                            )
                            _scan_signals += 1
                            _log_amr_check(symbol, "SIGNAL", "trade_opened", regime, adx, structure, side, price, atr / price, rvol, final_score, score_probe)
                            _ctx.entry_price[symbol] = _fill_price
                            _ctx.entry_atr[symbol]   = float(atr)
                            _ctx.entry_side[symbol]  = side
                            _live_cvd = 0.0
                            if _ws_market_state:
                                _c_5m = _ws_market_state.get_candles_with_live(symbol, "5m")
                                if _c_5m:
                                    _live_cvd = float(_c_5m[-1].get("cvd", 0.0))
                            _ctx.entry_cvd[symbol]   = _live_cvd
                            _ctx.trailing_sl.pop(symbol, None)
                            _ctx.trailing_activated.pop(symbol, None)
                            _opened = True
                            break
                    except Exception as e:
                        _last_open_error = e
                        logger.error(f"❌ [AMR] Failed to open trade {symbol}: {e}")
                    if _retry == 0:
                        await asyncio.sleep(1.0)
                if not _opened:
                    logger.warning(f"[AMR] open_trade final failure {symbol}: {_last_open_error}")
                    _ctx.exit_levels.pop(symbol, None)
                    if not _keep_failure_cooldown:
                        _ctx.last_entry_time.pop(symbol, None)

            except Exception as e:
                logger.error(f"[AMR] Error scanning {symbol}: {e}", exc_info=False)
                _log_amr_check(symbol, "REJECT", f"exception:{type(e).__name__}", regime, adx, structure, side, price, (atr / price) if (atr is not None and price) else None, rvol, None, score_probe)
                continue
            finally:
                # Always clear scanning flag to prevent deadlock
                self.ctx.scanning[symbol] = False

        # ── Scan summary (every cycle) ───────────────────────────────────────────
        if _scan_regime_summary and target_symbol is None:
            majority_amr_regime = max(_scan_regime_summary.items(), key=lambda item: item[1])[0]
            synced_base_regime = _amr_to_base_regime(majority_amr_regime)
            if self.engine.current_regime != synced_base_regime:
                previous_base_regime = self.engine.current_regime
                self.engine.set_current_regime(synced_base_regime)
                logger.info(
                    "[AMR] Majority regime: %s (base synced from %s)",
                    synced_base_regime,
                    previous_base_regime,
                )

        regime_str = " ".join(f"{k}:{v}" for k, v in sorted(_scan_regime_summary.items()))
        reject_str = " ".join(
            f"{reason}:{count}"
            for reason, count in sorted(
                self.ctx.scan_reject_summary.items(),
                key=lambda item: item[1],
                reverse=True,
            )[:6]
        )
        scan_log_fn = logger.info if target_symbol is None else logger.debug
        scan_log_fn(
            "[AMR SCAN] passed_regime=%d/%d signals=%d | %s | rejects=%s",
            _scan_passed_regime, len(self.engine.symbols), _scan_signals,
            regime_str or "all_neutral",
            reject_str or "none",
        )


    # ═══════════════════════════════════════════════════════════════════════════
    #  OVERRIDE BASE scan_signals
    # ═══════════════════════════════════════════════════════════════════════════

logger = logging.getLogger("bot")

class AmrPositionTracker:
    """Class-based position monitor and trailing stop manager (AMR v10)."""
    
    def __init__(self, context: AmrBotContext, engine: Any):
        self.ctx = context
        self.engine = engine
        
        # Load environment constants dynamically
        self.entry_cooldown_min = int(os.getenv("AMR_ENTRY_COOLDOWN_MIN", "15"))
        self.post_win_cooldown_min = int(os.getenv("AMR_POST_WIN_COOLDOWN_MIN", "5"))
        self.hard_cap_enabled = os.getenv("AMR_HARD_CAP_ENABLED", "true").lower() == "true"
        self.sl_atr_mult = float(os.getenv("AMR_SL_ATR_MULT", "1.5"))
        self.max_loss_r = float(os.getenv("AMR_MAX_LOSS_R", "2.0"))
        self.max_loss_usd = float(os.getenv("AMR_MAX_LOSS_USD", "0.35"))
        self.dynamic_sl_enabled = os.getenv("AMR_DYNAMIC_SL_ENABLED", "false").lower() == "true"
        self.use_trailing_stop = os.getenv("AMR_USE_TRAILING_STOP", "false").lower() == "true"
        self.trailing_activation_r = float(os.getenv("AMR_TRAILING_ACTIVATION_R", "0.5"))
        self.trailing_atr_mult = float(os.getenv("AMR_TRAILING_ATR_MULT", "1.2"))
        self.breakeven_buffer_atr = float(os.getenv("AMR_BREAKEVEN_BUFFER_ATR", "0.05"))
        self.scale_out_atr = float(os.getenv("AMR_SCALE_OUT_ATR", "1.0"))
        self.scale_out_pct = float(os.getenv("AMR_SCALE_OUT_PCT", "0.30"))

        # Option B Dynamic Early Exit Configuration
        self.early_exit_enabled = os.getenv("AMR_EARLY_EXIT_ENABLED", "true").lower() == "true"
        self.obi_long_exit = float(os.getenv("AMR_EARLY_EXIT_OBI_LONG", "-0.8"))
        self.obi_short_exit = float(os.getenv("AMR_EARLY_EXIT_OBI_SHORT", "0.8"))
        self.obi_persistence_ticks = int(os.getenv("AMR_EARLY_EXIT_OBI_PERSISTENCE", "3"))
        self.cvd_confirm_enabled = os.getenv("AMR_EARLY_EXIT_CVD_CONFIRM", "true").lower() == "true"
        self.cvd_div_exit_enabled = os.getenv("AMR_EARLY_EXIT_CVD_DIV", "true").lower() == "true"
        self.obi_consecutive_hits = {}

    def _check_dynamic_early_exit(self, symbol: str, side: str) -> tuple[bool, str]:
        if not self.early_exit_enabled:
            return False, ""
        obi = getattr(self.engine.base, "obi_cache", {}).get(symbol, 0.0)
        obi_exhausted = False
        if side == "LONG" and obi <= self.obi_long_exit:
            obi_exhausted = True
        elif side == "SHORT" and obi >= self.obi_short_exit:
            obi_exhausted = True
        if obi_exhausted:
            self.obi_consecutive_hits[symbol] = self.obi_consecutive_hits.get(symbol, 0) + 1
        else:
            self.obi_consecutive_hits[symbol] = 0
        c_5m = _ws_market_state.get_candles_with_live(symbol, "5m") if _ws_market_state is not None else []
        if self.obi_consecutive_hits.get(symbol, 0) >= self.obi_persistence_ticks:
            if self.cvd_confirm_enabled and c_5m:
                delta = float(c_5m[-1].get("delta", 0.0))
                if side == "LONG" and delta <= 0:
                    return True, f"obi_exhaustion(obi={obi:.2f},delta={delta:.0f})"
                if side == "SHORT" and delta >= 0:
                    return True, f"obi_exhaustion(obi={obi:.2f},delta={delta:.0f})"
            elif not self.cvd_confirm_enabled:
                return True, f"obi_exhaustion(obi={obi:.2f})"
        if c_5m:
            live_cvd = float(c_5m[-1].get("cvd", 0.0))
            if symbol not in self.ctx.entry_cvd:
                self.ctx.entry_cvd[symbol] = live_cvd
            cvd_change = live_cvd - self.ctx.entry_cvd[symbol]
            avg_abs_delta = sum(abs(float(c.get("delta", 0.0))) for c in c_5m) / len(c_5m) if c_5m else 0.0
            cvd_threshold_mult = float(os.getenv("AMR_EARLY_EXIT_CVD_THRESHOLD_MULT", "2.0"))
            cvd_threshold = avg_abs_delta * cvd_threshold_mult
            if side == "LONG" and cvd_change < -cvd_threshold:
                return True, f"realtime_cvd_collapse(change={cvd_change:.0f},thresh={-cvd_threshold:.0f})"
            if side == "SHORT" and cvd_change > cvd_threshold:
                return True, f"realtime_cvd_surge(change={cvd_change:.0f},thresh={cvd_threshold:.0f})"
        if self.cvd_div_exit_enabled:
            cvd_div = _amr_detect_cvd_divergence(symbol, "5m", lookback=12)
            if side == "LONG" and cvd_div == "BEARISH":
                return True, "cvd_bearish_divergence"
            if side == "SHORT" and cvd_div == "BULLISH":
                return True, "cvd_bullish_divergence"
        return False, ""

    async def monitor_loop(self):
        """Monitors open positions, syncs with exchange, and manages trailing stop/hard cap."""
        # Import helpers inside function to avoid circular dependencies during refactoring
        from trading_bot_v9_amr import (
            _get_candles_5m, _get_mark_price, _apply_amr_symbol_cooldown, 
            _amr_trailing_context, calculate_atr, _amr_log_trailing_gear
        )
        
        # Detect externally closed positions
        _current_positions = set(self.engine.position_symbols())
        _just_closed = self.ctx.prev_positions - _current_positions
        for _sym in _just_closed:
            if _sym not in self.ctx.last_entry_time or (time.time() - self.ctx.last_entry_time.get(_sym, 0)) > self.entry_cooldown_min * 60:
                self.ctx.last_entry_time[_sym] = time.time()
                logger.debug("[AMR Tracker] %s closed externally — entry cooldown applied", _sym)
        self.ctx.prev_positions = _current_positions

        for symbol, pos in self.engine.list_positions():
            try:
                if pos.get("_closing"):
                    continue
                
                # --- [NEW] PENDING_LIMIT CHECK ---
                if pos.get("_status") == "PENDING_LIMIT":
                    try:
                        _order_status = await self.engine.base.exchange.fetch_order(pos["order_id"], symbol)
                        _status = _order_status.get("status", "open")
                        if _status in ("closed", "filled"):
                            pos["_status"] = "OPEN"
                            pos["entry_price"] = float(_order_status.get("average") or pos.get("entry_price") or 0.0)
                            pos["amount"] = float(_order_status.get("filled") or pos.get("amount") or 0.0)
                            self.engine.set_position(symbol, pos)
                            self.engine.save_positions()
                            logger.info(f"✅ [AMR] Pullback Limit FILLED for {symbol} at {pos['entry_price']:.4f}")
                            
                            try:
                                sl_price = float(pos.get("sl") or 0.0)
                                tp_price = float(pos.get("tp") or 0.0)
                                if sl_price > 0 or tp_price > 0:
                                    pos_side = pos.get("side", "LONG") if getattr(self.engine.base, "POSITION_MODE_HEDGED", False) else "BOTH"
                                    reprotect_params = {
                                        "stopLoss":   {"triggerPrice": sl_price},
                                        "takeProfit": {"triggerPrice": tp_price},
                                        "positionSide": pos_side,
                                    }
                                    logger.info(f"🛡️ [AMR] Placing immediate SL/TP bracket orders for filled limit order {symbol} (SL={sl_price:.4f}, TP={tp_price:.4f})...")
                                    await self.engine.base._apply_bracket_orders(
                                        symbol, pos.get("side", "LONG"), pos["amount"], reprotect_params
                                    )
                            except Exception as _be:
                                logger.error(f"❌ [AMR] Failed to place immediate SL/TP on limit fill for {symbol}: {_be}")
                                
                            continue
                        elif time.time() > pos.get("expires_at", 0):
                            logger.info(f"⏳ [AMR] Pullback Limit EXPIRED for {symbol}, canceling")
                            await self.engine.base.exchange.cancel_order(pos["order_id"], symbol)
                            self.engine.base.positions.pop(symbol, None)
                            self.engine.save_positions()
                            continue
                        else:
                            continue
                    except Exception as e:
                        logger.error(f"[AMR] Error checking pending {symbol}: {e}")
                        continue
                # ---------------------------------
                
                live_pos = await self.engine.base.fetch_live_position(symbol)
                if not live_pos:
                    if not self.engine.has_position(symbol):
                        self.ctx.exit_levels.pop(symbol, None)
                        self.ctx.entry_price.pop(symbol, None)
                        self.ctx.entry_atr.pop(symbol, None)
                        self.ctx.entry_side.pop(symbol, None)
                        self.ctx.trailing_sl.pop(symbol, None)
                        self.ctx.trailing_activated.pop(symbol, None)
                        self.ctx.scale_out_done.pop(symbol, None)
                        self.ctx.entry_cvd.pop(symbol, None)
                        self.ctx.prev_positions.discard(symbol)
                        continue
                    
                    cancel_orders = getattr(self.engine.base, "cancel_symbol_orders", None)
                    if callable(cancel_orders):
                        await cancel_orders(symbol)
                    
                    logger.warning("[AMR Tracker] %s no live exchange position — cancelled orders and recording external close", symbol)
                    await self.engine.close_trade(symbol, reason="manual_or_external_close")
                    
                    self.ctx.exit_levels.pop(symbol, None)
                    self.ctx.entry_price.pop(symbol, None)
                    self.ctx.entry_atr.pop(symbol, None)
                    self.ctx.entry_side.pop(symbol, None)
                    self.ctx.trailing_sl.pop(symbol, None)
                    self.ctx.trailing_activated.pop(symbol, None)
                    self.ctx.scale_out_done.pop(symbol, None)
                    self.ctx.entry_cvd.pop(symbol, None)
                    self.ctx.prev_positions.discard(symbol)
                    _apply_amr_symbol_cooldown(symbol, self.post_win_cooldown_min * 60, "manual_or_external_close")
                    continue

                live_amount = float(live_pos.get("amount") or 0.0)
                live_entry = float(live_pos.get("entry_price") or 0.0)
                live_side = str(live_pos.get("side") or "").upper()
                synced_live_position = False
                synced_amount = False

                if live_side in ("LONG", "SHORT") and live_side != str(pos.get("side") or "").upper():
                    pos["side"] = live_side
                    synced_live_position = True
                if live_entry > 0 and abs(float(pos.get("entry_price") or 0.0) - live_entry) > max(live_entry * 0.000001, 1e-10):
                    pos["entry_price"] = live_entry
                    synced_live_position = True
                if live_amount > 0 and abs(float(pos.get("amount") or 0.0) - live_amount) > max(live_amount * 0.000001, 1e-9):
                    pos["amount"] = live_amount
                    synced_live_position = True
                    synced_amount = True

                if synced_live_position:
                    self.engine.set_position(symbol, pos)
                    self.engine.save_positions()
                    logger.warning(
                        "[AMR Tracker Sync] %s side=%s entry=%.8g amount=%.8g",
                        symbol, pos.get("side"), float(pos.get("entry_price") or 0.0), float(pos.get("amount") or 0.0)
                    )
                    trail_sl = float(pos.get("trail_sl") or 0.0)
                    if synced_amount and trail_sl > 0:
                        self.engine.update_exchange_sl_order(symbol, str(pos.get("side") or "").upper(), live_amount, trail_sl)
                        logger.warning("[AMR Tracker Trail] %s resubmitted SL after amount sync amount=%.8g sl=%.8g", symbol, live_amount, trail_sl)

                candles_5m = _get_candles_5m(symbol)
                if not candles_5m:
                    continue
                
                candle_close = float(candles_5m[-1]["close"])
                current_price = _get_mark_price(symbol, candle_close)
                side = str(pos.get("side") or self.ctx.entry_side.get(symbol) or "").upper()
                entry = float(pos.get("entry_price") or self.ctx.entry_price.get(symbol) or current_price)
                amount = float(pos.get("amount") or 0.0)
                atr = float(self.ctx.entry_atr.get(symbol) or 0.0)

                if atr <= 0 and len(candles_5m) >= 20:
                    closes = np.array([c["close"] for c in candles_5m])
                    highs = np.array([c["high"] for c in candles_5m])
                    lows = np.array([c["low"] for c in candles_5m])
                    atr = float(calculate_atr(highs, lows, closes, period=14))

                if side not in ("LONG", "SHORT") or entry <= 0 or atr <= 0:
                    continue

                _d = self.engine.indicator(symbol) or {}
                pnl_usd = (current_price - entry) * amount if side == "LONG" else (entry - current_price) * amount

                # Option B Dynamic Early Exit check with anti-spoofing protections
                early_exit, exit_reason = self._check_dynamic_early_exit(symbol, side)
                if early_exit:
                    logger.warning(f"🚨 [AMR EXIT] Option B Dynamic Early Exit triggered for {symbol} {side} at {current_price:.4f} (Reason: {exit_reason})")
                    await self.engine.close_trade(symbol, reason=f"early_exit:{exit_reason}")
                    self.ctx.trailing_sl.pop(symbol, None)
                    self.ctx.trailing_activated.pop(symbol, None)
                    self.ctx.scale_out_done.pop(symbol, None)
                    self.ctx.entry_price.pop(symbol, None)
                    self.ctx.entry_atr.pop(symbol, None)
                    self.ctx.entry_side.pop(symbol, None)
                    self.ctx.entry_cvd.pop(symbol, None)
                    continue

                if self.hard_cap_enabled:
                    if atr > 0 and amount > 0:
                        _one_r = atr * self.sl_atr_mult * amount
                        _hard_cap_threshold = -(_one_r * self.max_loss_r)
                    else:
                        _hard_cap_threshold = -self.max_loss_usd
                        
                    if pnl_usd < _hard_cap_threshold:
                        await self.engine.close_trade(symbol, reason="hard_cap_sl")
                        self.ctx.trailing_sl.pop(symbol, None)
                        self.ctx.trailing_activated.pop(symbol, None)
                        self.ctx.scale_out_done.pop(symbol, None)
                        self.ctx.entry_price.pop(symbol, None)
                        self.ctx.entry_atr.pop(symbol, None)
                        self.ctx.entry_side.pop(symbol, None)
                        self.ctx.entry_cvd.pop(symbol, None)
                        continue

                if (self.dynamic_sl_enabled or self.use_trailing_stop) and symbol not in self.ctx.trailing_sl:
                    _atr_zscore = float(_d.get("atr_zscore") or 0.0)
                    if _atr_zscore < 0:
                        _sl_mult = self.sl_atr_mult * 1.5
                    elif _atr_zscore < 1.0:
                        _sl_mult = self.sl_atr_mult * 1.3
                    else:
                        _sl_mult = self.sl_atr_mult
                        
                    self.ctx.trailing_sl[symbol] = entry - atr * _sl_mult if side == "LONG" else entry + atr * _sl_mult
                    self.ctx.trailing_activated[symbol] = False
                    logger.debug(f"[AMR Tracker] {symbol} {side} init SL={self.ctx.trailing_sl[symbol]:.4f}")

                if self.use_trailing_stop and symbol in self.ctx.trailing_sl:
                    profit_move = current_price - entry if side == "LONG" else entry - current_price
                    profit_atr = profit_move / atr if atr > 0 else 0.0
                    
                    # BUGFIX: original code called regime.regime without defining regime.
                    try:
                        safe_regime = _get_detector(symbol, "15m").last_regime
                    except Exception:
                        safe_regime = pos.get("regime") or "UNKNOWN"
                    trail_ctx = _amr_trailing_context(symbol, side, _d, current_price, profit_atr, regime=safe_regime)
                    
                    if profit_move >= atr * self.trailing_activation_r:
                        self.ctx.trailing_activated[symbol] = True
                        
                    # --- [NEW] Scale-Out Logic ---
                    if profit_atr >= self.scale_out_atr and not self.ctx.scale_out_done.get(symbol, False):
                        _scale_out_amount = round(amount * self.scale_out_pct, 4)
                        if _scale_out_amount > 0:
                            logger.info(f"💰 [AMR] Scale-Out {self.scale_out_pct*100}% triggered for {symbol} at {self.scale_out_atr}R profit. Amount: {_scale_out_amount}")
                            try:
                                create_order_fast_fn = getattr(self.engine.base, "create_order_fast", None)
                                if callable(create_order_fast_fn):
                                    self.engine.fire_and_forget(create_order_fast_fn(
                                        symbol=symbol,
                                        order_type="market",
                                        side="buy" if side == "SHORT" else "sell",
                                        amount=_scale_out_amount,
                                        params={"reduceOnly": True}
                                    ))
                                self.ctx.scale_out_done[symbol] = True
                            except Exception as _e:
                                logger.error(f"[AMR Tracker] Scale-Out error {symbol}: {_e}")

                    if self.ctx.trailing_activated.get(symbol):
                        # --- [NEW] Regime-Adaptive Trailing ---
                        _sys_regime = _d.get("regime", "UNKNOWN").upper()
                        if "TREND" in _sys_regime:
                            trail_mult = 2.5
                        elif "CHOP" in _sys_regime or "VOLATILE" in _sys_regime:
                            trail_mult = 1.0
                        else:
                            trail_mult = float(trail_ctx.get("trail_mult") or self.trailing_atr_mult)

                        if profit_atr > 1.5:
                            tightening = max(0.4, 1.0 - (profit_atr - 1.5) * 0.2)
                            trail_mult = trail_mult * tightening
                            
                        # Ensure breakeven covers at least 0.12% move to cover standard futures fees + slippage
                        min_fee_buffer = current_price * 0.0012
                        be_buffer = max(atr * self.breakeven_buffer_atr, min_fee_buffer)
                        
                        if side == "LONG":
                            new_sl = current_price - atr * trail_mult
                            if profit_atr >= self.scale_out_atr or self.ctx.trailing_activated.get(symbol):
                                new_sl = max(new_sl, entry + be_buffer)
                            self.ctx.trailing_sl[symbol] = max(self.ctx.trailing_sl[symbol], new_sl)
                            trail_updated = float(pos.get("trail_sl") or 0.0) < self.ctx.trailing_sl[symbol]
                        else:
                            new_sl = current_price + atr * trail_mult
                            if profit_atr >= self.scale_out_atr or self.ctx.trailing_activated.get(symbol):
                                new_sl = min(new_sl, entry - be_buffer)
                            self.ctx.trailing_sl[symbol] = min(self.ctx.trailing_sl[symbol], new_sl)
                            current_trail = float(pos.get("trail_sl") or 0.0)
                            trail_updated = current_trail == 0.0 or current_trail > self.ctx.trailing_sl[symbol]
                            
                        if trail_updated:
                            pos["trail_sl"] = self.ctx.trailing_sl[symbol]
                            pos["sl"] = self.ctx.trailing_sl[symbol]
                            self.engine.set_position(symbol, pos)
                            self.engine.save_positions()
                            self.engine.update_exchange_sl_order(symbol, side, amount, self.ctx.trailing_sl[symbol])
                            _amr_log_trailing_gear(symbol, side, trail_ctx, current_price, entry, atr, profit_atr)
                            
            except Exception as e:
                logger.warning("[AMR Tracker] monitor position error %s: %s", symbol, e)  # FIX: elevated debug->warning

# --- END INLINED CLASSES ---


_ctx = AmrBotContext()  # FIX: removed no-op self-assignments (x = x)
_scanner = AmrScanner(_ctx, _engine)
_tracker = AmrPositionTracker(_ctx, _engine)
# END AMR V10


# ═══════════════════════════════════════════════════════════════════════════
#  IMPORT CUSTOM MODULES
# ═══════════════════════════════════════════════════════════════════════════

import news_filter

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

try:
    from regime_detector_v2 import get_regime, RegimeDetector, RegimeResult
    from signal_generator_v3 import (
        SignalContext, SignalScore, compute_entry_score,
        validate_entry_frequency, calculate_ema, calculate_rsi, calculate_atr,
        calculate_macd, check_breakout_or_retest, check_bb_exit_reentry
    )
    from exit_logic_v3 import (
        calculate_exit_levels, check_take_profit, check_stop_loss,
        check_time_exit, check_force_exit_conditions, get_position_status,
        ExitLevels, PositionPhase
    )
    from risk_manager_v3 import PositionManager, RiskManager
except ImportError as e:
    print(f"[AMR Bot] Failed to import custom modules: {e}")
    print(f"[AMR Bot] Make sure regime_detector_v2.py, signal_generator_v3.py, etc. are in bot/ directory")
    sys.exit(1)

logger = logging.getLogger("bot")

# ═══════════════════════════════════════════════════════════════════════════
#  FIX DUPLICATE LOGGING HANDLERS
# ═══════════════════════════════════════════════════════════════════════════
# When base module is imported, logging.basicConfig() is called.
# Remove any duplicate handlers to prevent log duplication in dashboard.
# Keep only one FileHandler and optionally one StreamHandler
_unique_handlers = {}
_handler_types = {}
for handler in logger.handlers[:]:
    h_type = type(handler).__name__
    h_key = h_type
    
    # For FileHandler, also consider the filename to identify uniqueness
    if hasattr(handler, 'baseFilename'):
        h_key = f"{h_type}:{handler.baseFilename}"
    
    if h_key not in _unique_handlers:
        _unique_handlers[h_key] = handler
    else:
        logger.removeHandler(handler)
        if hasattr(handler, 'close'):
            handler.close()

# ═══════════════════════════════════════════════════════════════════════════
#  OPTIONAL NEW-MODULE IMPORTS (scoring_engine / entry_detector / websocket_engine)
#  Place the three files in the same bot/ directory and they are picked up
#  automatically.  If they are absent the bot continues with the legacy path.
# ═══════════════════════════════════════════════════════════════════════════

_HAS_SCORING_ENGINE  = False
_HAS_ENTRY_DETECTOR  = False
_HAS_WS_ENGINE       = False

try:
    from scoring_engine import ScoringEngine  # type: ignore
    _HAS_SCORING_ENGINE = True
    logger.info("[AMR] scoring_engine loaded ✓")
except ImportError:
    pass

try:
    from entry_detector import (  # type: ignore
        EntryDetector, EntrySignal,
        get_entry_signal, _detectors as _entry_detectors,
        _atr as _entry_atr,
    )
    _HAS_ENTRY_DETECTOR = True
    logger.info("[AMR] entry_detector loaded ✓")
except ImportError:
    pass

try:
    from websocket_engine import WebSocketEngine, MarketState  # type: ignore
    _HAS_WS_ENGINE = True
    logger.info("[AMR] websocket_engine loaded ✓")
except ImportError:
    pass

# ═══════════════════════════════════════════════════════════════════════════
#  CONFIGURATION & CONSTANTS
# ═══════════════════════════════════════════════════════════════════════════

try:
    from strategy_contract import Strategy  # type: ignore
except ImportError:
    Strategy = Any  # type: ignore

# Strategy configuration
AMR_STRATEGY_VERSION = os.getenv("AMR_STRATEGY_VERSION", "amr_v9_vwap_reclaim_accounting_2026_06_02")
AMR_SHADOW_LOG_ENABLED = os.getenv("AMR_SHADOW_LOG_ENABLED", "true").lower() == "true"
AMR_SHADOW_LOG_FILE = os.getenv("AMR_SHADOW_LOG_FILE", "amr_shadow_signals.jsonl")
AMR_VERBOSE_REJECT_LOGS = os.getenv("AMR_VERBOSE_REJECT_LOGS", "false").lower() == "true"
if not os.path.isabs(AMR_SHADOW_LOG_FILE):
    AMR_SHADOW_LOG_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), AMR_SHADOW_LOG_FILE)
AMR_REGIME_MODE_15M = os.getenv("AMR_REGIME_15M", "true").lower() == "true"  # Use 15m for regime
AMR_ENTRY_MODE_5M = os.getenv("AMR_ENTRY_5M", "true").lower() == "true"  # Use 5m for entry
AMR_MIN_SCORE = int(os.getenv("AMR_MIN_SCORE", "65"))  # default 65; поднять до 70+ через AMR_MIN_SCORE=70 в .env
AMR_RVOL_MIN = float(os.getenv("AMR_RVOL_MIN", "0.35"))  # Min relative volume (relaxed for testing)
AMR_LEGACY_MIN_SCORE = int(os.getenv("AMR_LEGACY_MIN_SCORE", str(max(AMR_MIN_SCORE, 80))))
AMR_LEGACY_RVOL_MIN = float(os.getenv("AMR_LEGACY_RVOL_MIN", str(max(AMR_RVOL_MIN, 1.2))))
AMR_LEGACY_STRICT_MODE = os.getenv("AMR_LEGACY_STRICT_MODE", "true").lower() in ("1", "true", "yes", "on")
AMR_LEGACY_STRICT_MIN_SCORE = int(os.getenv("AMR_LEGACY_STRICT_MIN_SCORE", "90"))
AMR_LEGACY_STRICT_RVOL_MIN = float(os.getenv("AMR_LEGACY_STRICT_RVOL_MIN", "1.50"))
AMR_LEGACY_STRICT_ADX_MIN = float(os.getenv("AMR_LEGACY_STRICT_ADX_MIN", "35"))
AMR_DYNAMIC_NON_CORE_STRICT_MODE = os.getenv("AMR_DYNAMIC_NON_CORE_STRICT_MODE", "true").lower() in ("1", "true", "yes", "on")
AMR_NON_CORE_MIN_SCORE = int(os.getenv("AMR_NON_CORE_MIN_SCORE", "90"))
AMR_NON_CORE_RVOL_MIN = float(os.getenv("AMR_NON_CORE_RVOL_MIN", "1.50"))
AMR_CONTINUATION_STRICT_MODE = os.getenv("AMR_CONTINUATION_STRICT_MODE", "true").lower() in ("1", "true", "yes", "on")
AMR_CONTINUATION_MIN_SCORE = int(os.getenv("AMR_CONTINUATION_MIN_SCORE", "85"))
AMR_CONTINUATION_RVOL_MIN = float(os.getenv("AMR_CONTINUATION_RVOL_MIN", "1.40"))
AMR_CONTINUATION_RAW_RVOL_MIN = float(os.getenv("AMR_CONTINUATION_RAW_RVOL_MIN", "1.00"))
AMR_CONTINUATION_ATR_ZSCORE_MIN = float(os.getenv("AMR_CONTINUATION_ATR_ZSCORE_MIN", "-1.50"))
AMR_RVOL_SYNC_MAX_LIFT = float(os.getenv("AMR_RVOL_SYNC_MAX_LIFT", "0.15"))
AMR_ATR_MIN_PCT = float(os.getenv("AMR_ATR_MIN_PCT", "0.0008"))  # Min ATR as % of price (relaxed for testing)
AMR_ATR_MAX_PCT = float(os.getenv("AMR_ATR_MAX_PCT", "0.015"))  # Max ATR for size reduction
AMR_RVOL_LOW = float(os.getenv("AMR_RVOL_LOW", "0.7"))  # Low RVOL penalty threshold
AMR_RVOL_HIGH = float(os.getenv("AMR_RVOL_HIGH", "2.0"))  # High RVOL bonus threshold
AMR_ENTRY_COOLDOWN_MIN = int(os.getenv("AMR_ENTRY_COOLDOWN_MIN", "15"))  # Minutes
AMR_POST_WIN_COOLDOWN_MIN = int(os.getenv("AMR_POST_WIN_COOLDOWN_MIN", "5"))
AMR_MAX_ENTRY_SLIPPAGE_PCT = float(os.getenv("AMR_MAX_ENTRY_SLIPPAGE_PCT", "0.5"))
AMR_MAX_ADVERSE_SIGNAL_DEVIATION_PCT = float(
    os.getenv("AMR_MAX_ADVERSE_SIGNAL_DEVIATION_PCT", str(AMR_MAX_ENTRY_SLIPPAGE_PCT))
)
AMR_SLIPPAGE_COOLDOWN_MIN = int(os.getenv("AMR_SLIPPAGE_COOLDOWN_MIN", "15"))
AMR_SIZE_USD_BASE = float(os.getenv("AMR_SIZE_USD", "10.0"))
AMR_LEVERAGE = int(os.getenv("AMR_LEVERAGE", "10"))
AMR_DAILY_STOP_PCT = float(os.getenv("AMR_DAILY_STOP_PCT", "0.02"))  # fallback when DAILY_LOSS_LIMIT is unset
AMR_MAX_CONSEC_LOSSES = int(os.getenv("AMR_MAX_CONSEC_LOSSES", "3"))  # Before pause
AMR_LOSS_PAUSE_MIN = int(os.getenv("AMR_LOSS_PAUSE_MIN", "30"))  # Pause duration
AMR_BOS_MIN_ADX = float(os.getenv("AMR_BOS_MIN_ADX", "35"))    # min ADX for BOS to act as alternative primary trigger
AMR_TREND_ADX_MIN = float(os.getenv("AMR_TREND_ADX_MIN", "25"))  # min ADX for TREND_BULL/BEAR entries (ADX<25 = weak trend)
AMR_MIN_PRICE    = float(os.getenv("AMR_MIN_PRICE", "0.005"))  # skip coins under $0.005 (sub-tick ATR → SL hits immediately)
AMR_ALLOW_NEUTRAL_TEST = os.getenv("AMR_ALLOW_NEUTRAL_TEST", "false").lower() == "true"  # PATCHED: NEUTRAL = нет чёткого режима, торговля без edge
AMR_NEUTRAL_ADX_MIN = float(os.getenv("AMR_NEUTRAL_ADX_MIN", "35"))
AMR_RELAXED_ENTRY_TEST = os.getenv("AMR_RELAXED_ENTRY_TEST", "false").lower() == "true"  # PATCHED: was "true" — caused unfiltered entries in any regime
AMR_ATR_HARD_FLOOR_PCT = float(os.getenv("AMR_ATR_HARD_FLOOR_PCT", "0.0006"))  # do not trade below this
AMR_MIN_SCORE_NEUTRAL_TEST = int(os.getenv("AMR_MIN_SCORE_NEUTRAL_TEST", "0"))  # allow deeper funnel in neutral test mode
AMR_RVOL_MIN_TEST = float(os.getenv("AMR_RVOL_MIN_TEST", "0.0"))  # test-mode RVOL gate
AMR_RECOVERY_MODE_AUTO = os.getenv("AMR_RECOVERY_MODE_AUTO", "true").lower() == "true"
AMR_RECOVERY_DAILY_PNL_TRIGGER = float(os.getenv("AMR_RECOVERY_DAILY_PNL_TRIGGER", "0.0"))
AMR_RECOVERY_WR_TRIGGER = float(os.getenv("AMR_RECOVERY_WR_TRIGGER", "0.45"))
AMR_LONG_RECOVERY_MIN_SCORE = int(os.getenv("AMR_LONG_RECOVERY_MIN_SCORE", "82"))
AMR_LONG_RECOVERY_ADX_MIN = float(os.getenv("AMR_LONG_RECOVERY_ADX_MIN", "35"))
AMR_LONG_RECOVERY_RVOL_MIN = float(os.getenv("AMR_LONG_RECOVERY_RVOL_MIN", "1.20"))
AMR_LONG_BAD_HOUR_MIN_SCORE = int(os.getenv("AMR_LONG_BAD_HOUR_MIN_SCORE", "88"))
AMR_LONG_BAD_HOURS_UTC = os.getenv("AMR_LONG_BAD_HOURS_UTC", "00,06,13,14")
AMR_SHORT_RECOVERY_MIN_SCORE = int(os.getenv("AMR_SHORT_RECOVERY_MIN_SCORE", "75"))
AMR_RECOVERY_LONG_SIZE_MULT = float(os.getenv("AMR_RECOVERY_LONG_SIZE_MULT", "0.50"))
AMR_QUIET_RELAX_AFTER_MIN = float(os.getenv("AMR_QUIET_RELAX_AFTER_MIN", "90"))
AMR_QUIET_RELAX_SCORE_DELTA = int(os.getenv("AMR_QUIET_RELAX_SCORE_DELTA", "4"))
AMR_QUIET_RELAX_RVOL_DELTA = float(os.getenv("AMR_QUIET_RELAX_RVOL_DELTA", "0.15"))
AMR_QUIET_RELAX_ADX_DELTA = float(os.getenv("AMR_QUIET_RELAX_ADX_DELTA", "3"))
# Stop loss improvements
AMR_USE_TRAILING_STOP = os.getenv("AMR_USE_TRAILING_STOP", "false").lower() == "true"
AMR_TRAILING_ATR_MULT = float(os.getenv("AMR_TRAILING_ATR_MULT", "1.2"))
AMR_TRAILING_ATR_MULT_TREND = float(os.getenv("AMR_TRAILING_ATR_MULT_TREND", "2.0"))
AMR_TRAILING_ATR_MULT_SIDEWAYS = float(os.getenv("AMR_TRAILING_ATR_MULT_SIDEWAYS", "0.8"))
AMR_TRAILING_ACTIVATION_R = float(os.getenv("AMR_TRAILING_ACTIVATION_R", "0.5"))
AMR_BREAKEVEN_BUFFER_ATR = float(os.getenv("AMR_BREAKEVEN_BUFFER_ATR", "0.05"))
AMR_TRAILING_ADAPTIVE_ATR_ENABLED = os.getenv(
    "AMR_TRAILING_ADAPTIVE_ATR_ENABLED",
    os.getenv("TRAILING_ADAPTIVE_ATR_ENABLED", "true"),
).lower() in ("1", "true", "yes")
AMR_TRAILING_ATR_ZSCORE_K = float(os.getenv("AMR_TRAILING_ATR_ZSCORE_K", os.getenv("TRAILING_ATR_ZSCORE_K", "0.25")))
AMR_TRAILING_ATR_ZSCORE_MAX = float(os.getenv("AMR_TRAILING_ATR_ZSCORE_MAX", os.getenv("TRAILING_ATR_ZSCORE_MAX", "3.0")))
AMR_TRAILING_ATR_MULT_MAX = float(os.getenv("AMR_TRAILING_ATR_MULT_MAX", os.getenv("TRAILING_ATR_MULT_MAX", "1.8")))
AMR_TRAILING_GEAR_LOG_ENABLED = os.getenv(
    "AMR_TRAILING_GEAR_LOG_ENABLED",
    os.getenv("TRAILING_GEAR_LOG_ENABLED", "true"),
).lower() in ("1", "true", "yes")
AMR_TRAILING_GEAR_LOG_MIN_SEC = float(os.getenv("AMR_TRAILING_GEAR_LOG_MIN_SEC", os.getenv("TRAILING_GEAR_LOG_MIN_SEC", "60")))
AMR_TRAILING_GEAR_EXHAUST_VWAP_DIST = float(os.getenv("AMR_TRAILING_GEAR_EXHAUST_VWAP_DIST", os.getenv("TRAILING_GEAR_EXHAUST_VWAP_DIST", "0.08")))
AMR_TRAILING_GEAR_HTF_RSI_HIGH = float(os.getenv("AMR_TRAILING_GEAR_HTF_RSI_HIGH", os.getenv("TRAILING_GEAR_HTF_RSI_HIGH", "72")))
AMR_TRAILING_GEAR_HTF_RSI_LOW = float(os.getenv("AMR_TRAILING_GEAR_HTF_RSI_LOW", os.getenv("TRAILING_GEAR_HTF_RSI_LOW", "28")))
AMR_MAX_LOSS_USD = float(os.getenv("AMR_MAX_LOSS_USD", "0.35"))  # fallback USD stop (used if ATR unavailable)
AMR_MAX_LOSS_R    = float(os.getenv("AMR_MAX_LOSS_R", "2.0"))     # ATR-normalised hard cap: стоп если убыток > N×1R
AMR_HARD_CAP_ENABLED = os.getenv("AMR_HARD_CAP_ENABLED", "true").lower() == "true"
AMR_SL_ATR_MULT = float(os.getenv("AMR_SL_ATR_MULT", "1.5"))
AMR_DYNAMIC_SL_ENABLED = os.getenv("AMR_DYNAMIC_SL_ENABLED", "false").lower() == "true"
# VWAP и HTF RSI фильтры (патч v3)
AMR_VWAP_FILTER_ENABLED = os.getenv("AMR_VWAP_FILTER", "true").lower() == "true"
AMR_RSI_HTF_MAX_LONG = float(os.getenv("AMR_RSI_HTF_MAX_LONG", "60.0"))  # LONG только если HTF RSI < этого
AMR_RSI_HTF_MIN_SHORT = float(os.getenv("AMR_RSI_HTF_MIN_SHORT", "40.0"))  # SHORT только если HTF RSI > этого

# --- Regime Profiles Definition ---
def _normalize_regime(regime: str) -> str:
    r = str(regime).upper()
    if "BULL" in r:
        return "TREND_BULL"
    elif "BEAR" in r:
        return "TREND_BEAR"
    elif "SIDEWAYS" in r:
        return "SIDEWAYS"
    else:
        return "NEUTRAL"

REGIME_PROFILES = {
    "TREND_BULL": {
        "min_score": int(os.getenv("AMR_PROFILE_BULL_MIN_SCORE", "60")),
        "min_score_short": int(os.getenv("AMR_PROFILE_BULL_MIN_SCORE_SHORT", "85")),
        "min_rvol": float(os.getenv("AMR_PROFILE_BULL_MIN_RVOL", "1.0")),
        "size_mult": 1.0,
        "risk_pct_mult": 1.0,
        "max_positions": int(os.getenv("AMR_PROFILE_BULL_MAX_POS", "8")),
        "allowed_sides": [x.strip().upper() for x in os.getenv("AMR_PROFILE_BULL_ALLOWED_SIDES", "LONG").split(",") if x.strip()],
        "trailing_atr_mult": float(os.getenv("AMR_PROFILE_BULL_TRAILING_ATR_MULT", "1.0")),
        "min_adx": float(os.getenv("AMR_PROFILE_BULL_MIN_ADX", "20")),
    },
    "TREND_BEAR": {
        "min_score": int(os.getenv("AMR_PROFILE_BEAR_MIN_SCORE", "75")),
        "min_score_long": int(os.getenv("AMR_PROFILE_BEAR_MIN_SCORE_LONG", "85")),
        "min_rvol": float(os.getenv("AMR_PROFILE_BEAR_MIN_RVOL", "1.4")),
        "size_mult": 1.0,
        "risk_pct_mult": 1.0,
        "max_positions": int(os.getenv("AMR_PROFILE_BEAR_MAX_POS", "4")),
        "allowed_sides": [x.strip().upper() for x in os.getenv("AMR_PROFILE_BEAR_ALLOWED_SIDES", "SHORT").split(",") if x.strip()],
        "trailing_atr_mult": float(os.getenv("AMR_PROFILE_BEAR_TRAILING_ATR_MULT", "0.8")),
        "min_adx": float(os.getenv("AMR_PROFILE_BEAR_MIN_ADX", "25")),
    },
    "SIDEWAYS": {
        "min_score": int(os.getenv("AMR_PROFILE_SIDEWAYS_MIN_SCORE", "70")),
        "min_rvol": float(os.getenv("AMR_PROFILE_SIDEWAYS_MIN_RVOL", "1.2")),
        "size_mult": 1.0,
        "risk_pct_mult": 1.0,
        "max_positions": int(os.getenv("AMR_PROFILE_SIDEWAYS_MAX_POS", "3")),
        "allowed_sides": [x.strip().upper() for x in os.getenv("AMR_PROFILE_SIDEWAYS_ALLOWED_SIDES", "LONG,SHORT").split(",") if x.strip()],
        "trailing_atr_mult": float(os.getenv("AMR_PROFILE_SIDEWAYS_TRAILING_ATR_MULT", "0.6")),
        "min_adx": float(os.getenv("AMR_PROFILE_SIDEWAYS_MIN_ADX", "15")),
    },
    "NEUTRAL": {
        "min_score": int(os.getenv("AMR_PROFILE_NEUTRAL_MIN_SCORE", "80")),
        "min_rvol": float(os.getenv("AMR_PROFILE_NEUTRAL_MIN_RVOL", "1.5")),
        "size_mult": 1.0,
        "risk_pct_mult": 1.0,
        "max_positions": int(os.getenv("AMR_PROFILE_NEUTRAL_MAX_POS", "2")),
        "allowed_sides": [x.strip().upper() for x in os.getenv("AMR_PROFILE_NEUTRAL_ALLOWED_SIDES", "LONG,SHORT").split(",") if x.strip()],
        "trailing_atr_mult": float(os.getenv("AMR_PROFILE_NEUTRAL_TRAILING_ATR_MULT", "0.7")),
        "min_adx": float(os.getenv("AMR_PROFILE_NEUTRAL_MIN_ADX", "20")),
    },
}

def _get_regime_profile(regime: str) -> dict:
    norm = _normalize_regime(regime)
    return REGIME_PROFILES.get(norm, REGIME_PROFILES["NEUTRAL"])

# Symbols (can override base)
AMR_SYMBOLS_RAW = os.getenv("AMR_SYMBOLS", "")
if AMR_SYMBOLS_RAW:
    _engine.set_symbols([s.strip() for s in AMR_SYMBOLS_RAW.split(",")])

AMR_DYNAMIC_UNIVERSE = os.getenv("AMR_DYNAMIC_UNIVERSE", "false").lower() == "true"
AMR_CORE_SYMBOLS_RAW = os.getenv("AMR_CORE_SYMBOLS", "")
AMR_DYNAMIC_TOP_N = int(os.getenv("AMR_DYNAMIC_TOP_N", "20"))
AMR_DYNAMIC_MAX_SYMBOLS = int(os.getenv("AMR_DYNAMIC_MAX_SYMBOLS", "45"))
AMR_DYNAMIC_PREFILTER_N = int(os.getenv("AMR_DYNAMIC_PREFILTER_N", "80"))
AMR_DYNAMIC_MIN_QUOTE_VOLUME = float(os.getenv("AMR_DYNAMIC_MIN_QUOTE_VOLUME", "20000000"))
AMR_DYNAMIC_MAX_SPREAD_PCT = float(os.getenv("AMR_DYNAMIC_MAX_SPREAD_PCT", "0.08"))
AMR_DYNAMIC_MIN_ATR_PCT = float(os.getenv("AMR_DYNAMIC_MIN_ATR_PCT", "0.0015"))
AMR_DYNAMIC_MAX_ATR_PCT = float(os.getenv("AMR_DYNAMIC_MAX_ATR_PCT", "0.025"))
AMR_DYNAMIC_SCAN_TIMEOUT_SEC = float(os.getenv("AMR_DYNAMIC_SCAN_TIMEOUT_SEC", "35"))
AMR_DYNAMIC_REFRESH_ENABLED = os.getenv("AMR_DYNAMIC_REFRESH_ENABLED", "true").lower() == "true"
AMR_DYNAMIC_REFRESH_MIN = float(os.getenv("AMR_DYNAMIC_REFRESH_MIN", "30"))
AMR_STATE_AUDIT_ENABLED = os.getenv("AMR_STATE_AUDIT_ENABLED", "true").lower() == "true"
AMR_STATE_AUDIT_INTERVAL_SEC = float(os.getenv("AMR_STATE_AUDIT_INTERVAL_SEC", "60"))
AMR_OPEN_POSITION_STALE_SEC = float(os.getenv("AMR_OPEN_POSITION_STALE_SEC", "180"))
AMR_OPEN_POSITION_REST_REFRESH_MIN_SEC = float(os.getenv("AMR_OPEN_POSITION_REST_REFRESH_MIN_SEC", "120"))
AMR_RECONCILE_REPAIR_ENABLED = os.getenv("AMR_RECONCILE_REPAIR_ENABLED", "true").lower() == "true"
AMR_RECONCILE_REPAIR_MIN = float(os.getenv("AMR_RECONCILE_REPAIR_MIN", "10"))
AMR_RECONCILE_LOOKBACK_HOURS = float(os.getenv("AMR_RECONCILE_LOOKBACK_HOURS", "8"))
AMR_RECONCILE_CLOSE_MATCH_SEC = float(os.getenv("AMR_RECONCILE_CLOSE_MATCH_SEC", "120"))
AMR_STATE_BACKUP_ENABLED = os.getenv("AMR_STATE_BACKUP_ENABLED", "true").lower() == "true"
AMR_STATE_BACKUP_MIN = float(os.getenv("AMR_STATE_BACKUP_MIN", "30"))
AMR_STATE_BACKUP_KEEP = int(os.getenv("AMR_STATE_BACKUP_KEEP", "12"))
AMR_BLOCK_LOG_AGGREGATE_SEC = float(os.getenv("AMR_BLOCK_LOG_AGGREGATE_SEC", "60"))
AMR_OPEN_ERROR_COOLDOWN_MIN = float(os.getenv("AMR_OPEN_ERROR_COOLDOWN_MIN", "30"))
AMR_UNSUPPORTED_SYMBOL_COOLDOWN_MIN = float(os.getenv("AMR_UNSUPPORTED_SYMBOL_COOLDOWN_MIN", "1440"))
AMR_STARTUP_NO_TRADE_SEC = float(os.getenv("AMR_STARTUP_NO_TRADE_SEC", "90"))
AMR_REQUIRE_FRESH_MARKPRICE_FOR_ENTRY = os.getenv("AMR_REQUIRE_FRESH_MARKPRICE_FOR_ENTRY", "true").lower() in ("1", "true", "yes")
AMR_ENTRY_MARK_MAX_AGE_SEC = float(os.getenv("AMR_ENTRY_MARK_MAX_AGE_SEC", "5"))
AMR_EXECUTION_GUARD_COOLDOWN_SEC = float(os.getenv("AMR_EXECUTION_GUARD_COOLDOWN_SEC", "180"))
AMR_PERSISTENT_COOLDOWNS = os.getenv("AMR_PERSISTENT_COOLDOWNS", "true").lower() in ("1", "true", "yes")
AMR_BLOCK_COUNTER_STRUCTURE = os.getenv("AMR_BLOCK_COUNTER_STRUCTURE", "true").lower() in ("1", "true", "yes")
AMR_FOMO_GUARD_ENABLED = os.getenv("AMR_FOMO_GUARD_ENABLED", "true").lower() in ("1", "true", "yes")
AMR_LONG_MAX_RSI = float(os.getenv("AMR_LONG_MAX_RSI", "74"))
AMR_SHORT_MIN_RSI = float(os.getenv("AMR_SHORT_MIN_RSI", "26"))
AMR_MAX_VWAP_DIST = float(os.getenv("AMR_MAX_VWAP_DIST", "0.08"))
AMR_BLOCK_TREND_VWAP_CHASE = os.getenv("AMR_BLOCK_TREND_VWAP_CHASE", "true").lower() in ("1", "true", "yes")
AMR_LONG_MAX_TREND_VWAP_DIST = float(os.getenv("AMR_LONG_MAX_TREND_VWAP_DIST", "0.04"))
AMR_SHORT_MAX_TREND_VWAP_DIST = float(os.getenv("AMR_SHORT_MAX_TREND_VWAP_DIST", "0.08"))
AMR_LONG_TICK_DELTA_MIN = float(os.getenv("AMR_LONG_TICK_DELTA_MIN", "-0.2"))
AMR_SHORT_TICK_DELTA_MAX = float(os.getenv("AMR_SHORT_TICK_DELTA_MAX", "0.2"))
AMR_RESTORE_RECENT_LOSS_COOLDOWNS = os.getenv("AMR_RESTORE_RECENT_LOSS_COOLDOWNS", "true").lower() in ("1", "true", "yes")
AMR_RECENT_LOSS_RESTORE_HOURS = float(os.getenv("AMR_RECENT_LOSS_RESTORE_HOURS", "6"))
AMR_BLOCK_BEARISH_STRUCTURE_LONG = os.getenv("AMR_BLOCK_BEARISH_STRUCTURE_LONG", "false").lower() in ("1", "true", "yes")
AMR_BLOCK_FADED_LONG_MOMENTUM = os.getenv("AMR_BLOCK_FADED_LONG_MOMENTUM", "true").lower() in ("1", "true", "yes")
AMR_LONG_FADED_RSI_MAX = float(os.getenv("AMR_LONG_FADED_RSI_MAX", "50"))
AMR_LONG_FADED_MACD_MAX = float(os.getenv("AMR_LONG_FADED_MACD_MAX", "0"))
AMR_BLOCK_SHORT_MICRO_BULL = os.getenv("AMR_BLOCK_SHORT_MICRO_BULL", "true").lower() in ("1", "true", "yes")
AMR_SHORT_MICRO_BULL_MACD_MIN = float(os.getenv("AMR_SHORT_MICRO_BULL_MACD_MIN", "0"))
AMR_SHORT_MICRO_BULL_TICK_MIN = float(os.getenv("AMR_SHORT_MICRO_BULL_TICK_MIN", "0.10"))
AMR_SHORT_MICRO_BULL_AGGRESSION_MIN = float(os.getenv("AMR_SHORT_MICRO_BULL_AGGRESSION_MIN", "0.58"))
AMR_BLOCK_SHORT_VWAP_RECLAIM = os.getenv("AMR_BLOCK_SHORT_VWAP_RECLAIM", "true").lower() in ("1", "true", "yes")
AMR_SHORT_RECLAIM_MIN_VWAP_DIST = float(os.getenv("AMR_SHORT_RECLAIM_MIN_VWAP_DIST", "0.02"))
AMR_SHORT_RECLAIM_MACD_MIN = float(os.getenv("AMR_SHORT_RECLAIM_MACD_MIN", "0"))
AMR_SHORT_RECLAIM_MIN_RSI = float(os.getenv("AMR_SHORT_RECLAIM_MIN_RSI", "55"))
AMR_SHORT_RECLAIM_MIN_HTF_RSI = float(os.getenv("AMR_SHORT_RECLAIM_MIN_HTF_RSI", "52"))
AMR_TOXIC_SYMBOL_QUARANTINE = os.getenv("AMR_TOXIC_SYMBOL_QUARANTINE", "true").lower() in ("1", "true", "yes")
AMR_TOXIC_SYMBOL_HARD_BLOCK = os.getenv("AMR_TOXIC_SYMBOL_HARD_BLOCK", "false").lower() in ("1", "true", "yes")
AMR_TOXIC_SYMBOL_TIGHTENING = os.getenv("AMR_TOXIC_SYMBOL_TIGHTENING", "true").lower() in ("1", "true", "yes")
AMR_TOXIC_SYMBOL_MIN_TRADES = int(os.getenv("AMR_TOXIC_SYMBOL_MIN_TRADES", "4"))
AMR_TOXIC_SYMBOL_CONSEC_LOSSES = int(os.getenv("AMR_TOXIC_SYMBOL_CONSEC_LOSSES", "2"))
AMR_TOXIC_SYMBOL_MIN_TOTAL_LOSS_USD = float(os.getenv("AMR_TOXIC_SYMBOL_MIN_TOTAL_LOSS_USD", "0.75"))
AMR_TOXIC_SYMBOL_MAX_AVG_PNL_USD = float(os.getenv("AMR_TOXIC_SYMBOL_MAX_AVG_PNL_USD", "-0.10"))
AMR_TOXIC_SYMBOL_LOOKBACK_TRADES = int(os.getenv("AMR_TOXIC_SYMBOL_LOOKBACK_TRADES", "250"))
AMR_TOXIC_SYMBOL_LOOKBACK_HOURS = float(os.getenv("AMR_TOXIC_SYMBOL_LOOKBACK_HOURS", "72"))
AMR_TOXIC_SYMBOL_REFRESH_SEC = float(os.getenv("AMR_TOXIC_SYMBOL_REFRESH_SEC", "600"))
AMR_TOXIC_SYMBOL_MIN_SCORE = float(os.getenv("AMR_TOXIC_SYMBOL_MIN_SCORE", "85"))
AMR_TOXIC_SYMBOL_SCORE_BUMP = float(os.getenv("AMR_TOXIC_SYMBOL_SCORE_BUMP", "8"))
AMR_TOXIC_SYMBOL_MIN_RVOL = float(os.getenv("AMR_TOXIC_SYMBOL_MIN_RVOL", "1.35"))
AMR_TOXIC_SYMBOL_RVOL_BUMP = float(os.getenv("AMR_TOXIC_SYMBOL_RVOL_BUMP", "0.25"))
AMR_TOXIC_SYMBOL_MIN_ADX = float(os.getenv("AMR_TOXIC_SYMBOL_MIN_ADX", "32"))
AMR_AUDIT_RECONCILE_EXCHANGE_ONLY = os.getenv("AMR_AUDIT_RECONCILE_EXCHANGE_ONLY", "true").lower() in ("1", "true", "yes")
AMR_AUDIT_RECONCILE_AFTER = int(os.getenv("AMR_AUDIT_RECONCILE_AFTER", "2"))
AMR_AUDIT_RECONCILE_MIN_SEC = float(os.getenv("AMR_AUDIT_RECONCILE_MIN_SEC", "120"))

_AMR_BOT_DIR = os.path.dirname(os.path.abspath(__file__))
_AMR_DATASET_FILE = os.path.join(_AMR_BOT_DIR, "training_dataset.jsonl")
_AMR_RECON_AUDIT_FILE = os.path.join(_AMR_BOT_DIR, "amr_reconciliation_audit.jsonl")
_AMR_UNIVERSE_AUDIT_FILE = os.path.join(_AMR_BOT_DIR, "amr_universe_audit.jsonl")
_AMR_STATE_AUDIT_FILE = os.path.join(_AMR_BOT_DIR, "amr_state_audit.jsonl")
_AMR_COOLDOWN_FILE = os.path.join(_AMR_BOT_DIR, os.getenv("AMR_COOLDOWN_FILE", "amr_cooldowns.json"))
_AMR_UNSUPPORTED_SYMBOLS_FILE = os.path.join(
    _AMR_BOT_DIR,
    os.getenv("AMR_UNSUPPORTED_SYMBOLS_FILE", "amr_unsupported_symbols.json"),
)
_AMR_BACKUP_DIR = os.path.join(_AMR_BOT_DIR, "state_backups")


def _amr_apply_base_runtime_config() -> None:
    """Keep the legacy runtime config aligned with AMR production settings."""
    try:
        _base.LEVERAGE = AMR_LEVERAGE
        _base.BTC_LEVERAGE = AMR_LEVERAGE
        _base.RVOL_MIN_THRESHOLD = AMR_RVOL_MIN
        _base.BOT_LABEL = f"{getattr(_base, 'BOT_LABEL', 'Bot')} + AMR prod"
    except Exception as exc:
        logger.warning("[AMR CONFIG] failed to sync base runtime config: %s", exc)


def _amr_decision_config() -> AmrDecisionConfig:
    return AmrDecisionConfig(
        allow_neutral_test=AMR_ALLOW_NEUTRAL_TEST,
        trend_adx_min=AMR_TREND_ADX_MIN,
        min_price=AMR_MIN_PRICE,
        atr_min_pct=AMR_ATR_HARD_FLOOR_PCT if AMR_RELAXED_ENTRY_TEST else AMR_ATR_MIN_PCT,
    )


def _amr_signed_vwap_dist(d: Optional[Dict[str, Any]], price: float) -> float:
    if not d:
        return 0.0
    try:
        raw = d.get("dist_vwap")
        if raw not in (None, ""):
            return float(raw)
    except Exception:
        pass
    try:
        vwap = float(d.get("vwap") or 0.0)
        px = float(price or d.get("price") or 0.0)
        if vwap > 0 and px > 0:
            return (px - vwap) / vwap
    except Exception:
        pass
    return 0.0


def _amr_tick_delta(symbol: str, d: Optional[Dict[str, Any]]) -> float:
    try:
        raw = (d or {}).get("tick_delta")
        if raw not in (None, ""):
            return float(raw)
    except Exception:
        pass
    try:
        return float(getattr(_base, "_get_tick_delta")(symbol))
    except Exception:
        return 0.0


def _amr_htf_rsi(symbol: str, d: Optional[Dict[str, Any]]) -> float:
    try:
        raw = (d or {}).get("rsi_htf")
        if raw not in (None, "", 0):
            return float(raw)
    except Exception:
        pass
    try:
        htf = getattr(_base, "latest_indicators_htf", {}).get(symbol, {}) or {}
        raw = htf.get("rsi")
        if raw not in (None, "", 0):
            return float(raw)
    except Exception:
        pass
    return 50.0

# ═══════════════════════════════════════════════════════════════════════════
#  GLOBAL STATE
# ═══════════════════════════════════════════════════════════════════════════

_ctx.position_manager = PositionManager()
_ctx.risk_manager = RiskManager(float(os.getenv("DEPOSIT_USD", "1000")))
_ctx.exit_levels: Dict[str, ExitLevels] = {}  # symbol -> ExitLevels
_ctx.last_entry_time: Dict[str, float] = {}  # symbol -> unix timestamp
_ctx.process_start_time = time.time()
_ctx.regime_detectors: Dict[str, RegimeDetector] = {}  # symbol:timeframe -> detector
_ctx.daily_reset_time = 0
_ctx.scan_counter = 0
_ctx.signal_cache: Dict[str, Dict] = {}  # symbol -> last signal info

# ── New-module global instances ─────────────────────────────────────────────
_ws_engine:        Optional[Any] = None   # WebSocketEngine
_ws_market_state:  Optional[Any] = None   # MarketState (from ws engine)
_ctx.ws_restart_event: Optional[asyncio.Event] = None
_ctx.scoring_eng:  Optional[Any] = None   # ScoringEngine
_ctx.trailing_sl: Dict[str, float] = {}
_ctx.trailing_activated: Dict[str, bool] = {}
_ctx.trailing_gear_log_state: Dict[str, tuple] = {}
_ctx.entry_price: Dict[str, float] = {}
_ctx.entry_atr: Dict[str, float] = {}
_ctx.entry_side: Dict[str, str] = {}
_ctx.prev_positions: set = set()  # tracks previous cycle positions to detect external closes
_ctx.scan_locks: Dict[str, Semaphore] = {}  # per-symbol scanning locks to prevent duplication
_ctx.scanning: Dict[str, bool] = {}  # per-symbol flag to track active scans
_ctx.open_trade_lock = asyncio.Lock()
_ctx.block_log_summary: Dict[str, int] = {}
_ctx.block_log_last_flush = 0.0
_ctx.runtime_unsupported_symbols: set[str] = set()
_ctx.toxic_symbol_cache: set[str] = set()
_ctx.toxic_symbol_cache_ts = 0.0
_ctx.open_position_rest_refresh_ts: Dict[str, float] = {}
_ctx.persistent_cooldowns: Dict[str, Dict[str, Any]] = {}
_ctx.audit_mismatch_counts: Dict[str, int] = {}
_ctx.consecutive_symbol_losses: Dict[str, int] = {}
_ctx.audit_reconcile_ts = 0.0

def _amr_save_cooldowns() -> None:
    if not AMR_PERSISTENT_COOLDOWNS:
        return
    now = time.time()
    active = {
        sym: rec for sym, rec in _ctx.persistent_cooldowns.items()
        if float(rec.get("until") or 0.0) > now
    }
    _ctx.persistent_cooldowns.clear()
    _ctx.persistent_cooldowns.update(active)
    try:
        tmp = f"{_AMR_COOLDOWN_FILE}.tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(active, fh, ensure_ascii=False, indent=2, sort_keys=True)
        os.replace(tmp, _AMR_COOLDOWN_FILE)
    except Exception as exc:
        logger.debug("[AMR] cooldown save failed: %s", exc)


def _amr_record_persistent_cooldown(symbol: str, until: float, reason: str) -> None:
    if not AMR_PERSISTENT_COOLDOWNS or not symbol:
        return
    if until <= time.time():
        return
    prev = _ctx.persistent_cooldowns.get(symbol) or {}
    if float(prev.get("until") or 0.0) > until:
        return
    _ctx.persistent_cooldowns[symbol] = {
        "until": float(until),
        "reason": str(reason),
        "updated": time.time(),
    }
    _amr_save_cooldowns()


def _amr_load_persistent_cooldowns() -> None:
    if not AMR_PERSISTENT_COOLDOWNS:
        return
    try:
        with open(_AMR_COOLDOWN_FILE, "r", encoding="utf-8") as fh:
            raw = json.load(fh)
    except FileNotFoundError:
        raw = {}
    except Exception as exc:
        logger.warning("[AMR] cooldown load failed: %s", exc)
        return

    now = time.time()
    loaded = 0
    for symbol, rec in (raw or {}).items():
        try:
            until = float((rec or {}).get("until") or 0.0)
            if until <= now:
                continue
            reason = str((rec or {}).get("reason") or "persisted")
            remaining = until - now
            _ctx.persistent_cooldowns[symbol] = {
                "until": until,
                "reason": reason,
                "updated": float((rec or {}).get("updated") or now),
            }
            _ctx.last_entry_time[symbol] = until - (AMR_ENTRY_COOLDOWN_MIN * 60)
            _ctx.position_manager.loss_cooldowns[symbol] = until
            apply_base_cooldown = getattr(_engine.base, "apply_symbol_cooldown", None)
            if callable(apply_base_cooldown):
                apply_base_cooldown(symbol, remaining)
            loaded += 1
        except Exception as exc:
            logger.debug("[AMR] cooldown restore failed %s: %s", symbol, exc)
    loaded += _amr_restore_recent_loss_cooldowns_from_dataset()
    _amr_save_cooldowns()
    if loaded:
        logger.warning("[AMR] restored %d persistent symbol cooldowns", loaded)


def _amr_restore_recent_loss_cooldowns_from_dataset() -> int:
    if not AMR_RESTORE_RECENT_LOSS_COOLDOWNS:
        return 0
    now = time.time()
    cutoff = now - max(0.0, AMR_RECENT_LOSS_RESTORE_HOURS) * 3600.0
    restored = 0
    try:
        with open(_AMR_DATASET_FILE, "r", encoding="utf-8") as fh:
            lines = fh.readlines()[-500:]
    except FileNotFoundError:
        return 0
    except Exception as exc:
        logger.debug("[AMR] recent loss cooldown restore failed: %s", exc)
        return 0

    for line in lines:
        try:
            row = json.loads(line)
            symbol = str(row.get("symbol") or "")
            pnl = float(row.get("pnl") or 0.0)
            dt_text = str(row.get("dt") or "")
            if not symbol or pnl >= 0.0 or not dt_text:
                continue
            closed_dt = _dt.datetime.fromisoformat(dt_text.replace("Z", "+00:00"))
            if closed_dt.tzinfo is None:
                closed_dt = closed_dt.replace(tzinfo=_dt.timezone.utc)
            closed_ts = closed_dt.timestamp()
            if closed_ts < cutoff:
                continue
            until = closed_ts + AMR_LOSS_PAUSE_MIN * 60.0
            if until <= now:
                continue
            prev_until = float(_ctx.persistent_cooldowns.get(symbol, {}).get("until") or 0.0)
            if prev_until >= until:
                continue
            reason = f"recent_loss:{row.get('exit_reason') or 'unknown'}"
            _ctx.persistent_cooldowns[symbol] = {
                "until": until,
                "reason": reason,
                "updated": now,
            }
            _ctx.last_entry_time[symbol] = until - (AMR_ENTRY_COOLDOWN_MIN * 60)
            _ctx.position_manager.loss_cooldowns[symbol] = until
            apply_base_cooldown = getattr(_engine.base, "apply_symbol_cooldown", None)
            if callable(apply_base_cooldown):
                apply_base_cooldown(symbol, until - now)
            restored += 1
        except Exception as exc:
            logger.debug("[AMR] recent loss row restore skipped: %s", exc)
    return restored

def _apply_amr_symbol_cooldown(symbol: str, cooldown_sec: float, reason: str) -> None:
    """Apply a symbol cooldown in both AMR and the base engine."""
    if not symbol or cooldown_sec <= 0:
        return
    now = time.time()
    cooldown_sec = float(cooldown_sec)
    _ctx.last_entry_time[symbol] = now + cooldown_sec - (AMR_ENTRY_COOLDOWN_MIN * 60)
    apply_base_cooldown = getattr(_engine.base, "apply_symbol_cooldown", None)
    if callable(apply_base_cooldown):
        try:
            apply_base_cooldown(symbol, cooldown_sec)
        except Exception as exc:
            logger.debug("[AMR] base cooldown failed for %s: %s", symbol, exc)
    _ctx.position_manager.loss_cooldowns[symbol] = max(
        _ctx.position_manager.loss_cooldowns.get(symbol, 0.0),
        now + cooldown_sec,
    )
    _amr_record_persistent_cooldown(symbol, now + cooldown_sec, reason)
    logger.info("[AMR] %s cooldown %.1f min (%s)", symbol, cooldown_sec / 60, reason)

def _sync_amr_risk_from_trade_event(event: dict) -> None:
    sym = event.get("symbol")
    pnl = float(event.get("pnl") or 0.0)
    try:
        if sym:
            _ctx.exit_levels.pop(sym, None)
            _ctx.entry_price.pop(sym, None)
            _ctx.entry_atr.pop(sym, None)
            _ctx.entry_side.pop(sym, None)
            _ctx.trailing_sl.pop(sym, None)
            _ctx.trailing_activated.pop(sym, None)
            _ctx.prev_positions.discard(sym)
        _ctx.risk_manager.record_trade_result(pnl, 0.0)
        _sync_amr_daily_pnl_from_base()
        if pnl < 0:
            _ctx.consecutive_symbol_losses[sym] = _ctx.consecutive_symbol_losses.get(sym, 0) + 1
            if _ctx.consecutive_symbol_losses[sym] >= 2:
                logger.warning("[AMR TOXIC] %s reached 2 consecutive losses. Banning for 12 hours.", sym)
                _apply_amr_symbol_cooldown(sym, 12 * 3600, "2 consecutive losses (toxic coin)")
                _ctx.consecutive_symbol_losses[sym] = 0
            else:
                _ctx.position_manager.mark_loss(sym, cooldown_sec=AMR_LOSS_PAUSE_MIN * 60)
                _apply_amr_symbol_cooldown(sym, AMR_LOSS_PAUSE_MIN * 60, "post_loss")
        else:
            _ctx.consecutive_symbol_losses.pop(sym, None)
            _ctx.position_manager.clear_loss_cooldown(sym)
            _apply_amr_symbol_cooldown(sym, AMR_POST_WIN_COOLDOWN_MIN * 60, "post_win")
    except Exception as exc:
        logger.debug("[AMR] risk sync failed for %s: %s", sym, exc)


def _amr_can_open_position(symbol: str, side: str, regime: str) -> tuple[bool, Optional[str]]:
    """Evaluate AMR position limits from an engine-state snapshot."""
    profile = _get_regime_profile(regime)
    max_pos = profile.get("max_positions", 4)
    return _ctx.position_manager.can_open_position(
        symbol,
        side,
        regime,
        positions=_engine.position_limit_snapshot(),
        max_positions=max_pos,
    )


if _engine.register_trade_event_sink(_sync_amr_risk_from_trade_event):
    logger.info("[AMR] Trade event sink registered")
else:
    logger.warning("[AMR] Base trade event sink API missing; AMR risk sync disabled")


# ═══════════════════════════════════════════════════════════════════════════
#  HELPER FUNCTIONS
# ═══════════════════════════════════════════════════════════════════════════

def _get_detector(symbol: str, timeframe: str) -> RegimeDetector:
    """Get or create regime detector for symbol:timeframe"""
    key = f"{symbol}:{timeframe}"
    if key not in _ctx.regime_detectors:
        _ctx.regime_detectors[key] = RegimeDetector()
    return _ctx.regime_detectors[key]


def _get_scan_lock(symbol: str) -> Semaphore:
    """Get or create scan lock for symbol to prevent parallel scanning."""
    if symbol not in _ctx.scan_locks:
        _ctx.scan_locks[symbol] = Semaphore(1)
    return _ctx.scan_locks[symbol]


def _candles_to_dict_list(candles: np.ndarray) -> List[Dict]:
    """Convert OHLCV array to list of dicts for regime detector"""
    result = []
    if len(candles) == 0:
        return result

    # Assume candles is from ccxt: [timestamp, open, high, low, close, volume]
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


def _amr_ws_candles_to_ohlcv(candles: list[dict]) -> list[list[float]]:
    out = []
    for c in candles:
        try:
            out.append([
                int(c.get("open_time") or c.get("timestamp") or 0),
                float(c["open"]),
                float(c["high"]),
                float(c["low"]),
                float(c["close"]),
                float(c.get("volume", 0.0)),
            ])
        except Exception:
            continue
    return [row for row in out if row[0] > 0]


def _amr_refresh_base_indicator_from_ws(symbol: str, tf: str) -> None:
    """Keep legacy latest_indicators fresh for WS-only symbols."""
    if _ws_market_state is None:
        return
    candles = _ws_market_state.get_closed_candles(symbol, tf)
    if len(candles) < 50:
        return
    raw = _amr_ws_candles_to_ohlcv(candles)
    if not raw:
        return
    base = _engine.base
    try:
        insert = getattr(base, "_insert_candles")
        calc = getattr(base, "calculate_indicators")
        is_bad_rsi = getattr(base, "_is_bad_rsi")
        if tf == "5m":
            base.ohlcv_cache[symbol] = insert(base._ohlcv_raw[symbol], raw)
            ind = calc(base.ohlcv_cache[symbol])
            if ind and not is_bad_rsi(ind["rsi"]):
                ind["_updated_ts"] = time.time()
                base.latest_indicators[symbol] = ind
        elif tf == "15m":
            base.ohlcv_htf_cache[symbol] = insert(base._ohlcv_htf_raw[symbol], raw)
            ind = calc(base.ohlcv_htf_cache[symbol])
            if ind and not is_bad_rsi(ind["rsi"]):
                ind["_updated_ts"] = time.time()
                base.latest_indicators_htf[symbol] = ind
    except Exception as exc:
        logger.debug("[AMR] WS indicator refresh failed %s %s: %s", symbol, tf, exc)


def _calculate_rvol(current_vol: float, avg_vol: float) -> float:
    """Relative Volume = current / average"""
    if avg_vol <= 0:
        return 1.0
    return current_vol / avg_vol


def _symbol_base(symbol: str) -> str:
    """Return base asset for symbols like BNB/USDT:USDT."""
    return str(symbol).split("/")[0].split(":")[0].upper()


def _amr_load_unsupported_symbols() -> None:
    try:
        if not os.path.exists(_AMR_UNSUPPORTED_SYMBOLS_FILE):
            return
        with open(_AMR_UNSUPPORTED_SYMBOLS_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        symbols = data.get("symbols", data) if isinstance(data, dict) else data
        if not isinstance(symbols, list):
            return
        loaded = {_symbol_base(str(s)) for s in symbols if str(s).strip()}
        loaded.discard("")
        if loaded:
            _ctx.runtime_unsupported_symbols.update(loaded)
            logger.warning("[AMR] loaded persistent unsupported symbols=%s", sorted(loaded))
    except Exception as exc:
        logger.warning("[AMR] unsupported-symbol load failed: %s", exc)


def _amr_save_unsupported_symbols() -> None:
    try:
        data = {
            "updated_at": _dt.datetime.now(_dt.timezone.utc).isoformat(),
            "symbols": sorted(_ctx.runtime_unsupported_symbols),
        }
        tmp = f"{_AMR_UNSUPPORTED_SYMBOLS_FILE}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.replace(tmp, _AMR_UNSUPPORTED_SYMBOLS_FILE)
    except Exception as exc:
        logger.warning("[AMR] unsupported-symbol save failed: %s", exc)


_amr_load_unsupported_symbols()


def _amr_toxic_symbol_quarantine() -> set:
    """Return symbols that need temporary quality tightening.

    Older versions hard-blacklisted these symbols. In production this is too blunt:
    a symbol can become tradable again, and a strong A+ setup should still be
    allowed. Hard blocking remains available through AMR_TOXIC_SYMBOL_HARD_BLOCK.
    """
    if not AMR_TOXIC_SYMBOL_QUARANTINE:
        return set()

    now = time.time()
    if now - _ctx.toxic_symbol_cache_ts < AMR_TOXIC_SYMBOL_REFRESH_SEC:
        return set(_ctx.toxic_symbol_cache)

    by_symbol: Dict[str, list[float]] = {}
    cutoff_ts = 0.0
    if AMR_TOXIC_SYMBOL_LOOKBACK_HOURS > 0:
        cutoff_ts = now - AMR_TOXIC_SYMBOL_LOOKBACK_HOURS * 3600.0
    try:
        rows = _amr_recent_jsonl(_AMR_DATASET_FILE, limit=max(AMR_TOXIC_SYMBOL_LOOKBACK_TRADES, 1))
        for row in rows:
            if cutoff_ts:
                row_ts = _amr_trade_ts(row)
                if row_ts and row_ts < cutoff_ts:
                    continue
            try:
                pnl = float(row.get("pnl"))
            except Exception:
                continue
            symbol = row.get("symbol") or row.get("sym") or ""
            base = _symbol_base(symbol)
            if not base:
                continue
            by_symbol.setdefault(base, []).append(pnl)
    except Exception as exc:
        logger.debug("[AMR TOXIC] quarantine refresh failed: %s", exc)
        return set(_ctx.toxic_symbol_cache)

    toxic: set[str] = set()
    min_total_loss = abs(AMR_TOXIC_SYMBOL_MIN_TOTAL_LOSS_USD)
    consec_losses = max(0, AMR_TOXIC_SYMBOL_CONSEC_LOSSES)
    for base, pnls in by_symbol.items():
        recent_loss_streak = (
            consec_losses > 0
            and len(pnls) >= consec_losses
            and all(p < 0 for p in pnls[-consec_losses:])
        )
        enough_sample = len(pnls) >= AMR_TOXIC_SYMBOL_MIN_TRADES
        total = sum(pnls)
        avg = total / len(pnls) if pnls else 0.0
        bad_expectancy = enough_sample and (
            total <= -min_total_loss or avg <= AMR_TOXIC_SYMBOL_MAX_AVG_PNL_USD
        )
        if recent_loss_streak or bad_expectancy:
            toxic.add(base)

    if toxic != _ctx.toxic_symbol_cache:
        logger.warning(
            "[AMR TOXIC] tightened symbols=%s consecutive_losses=%d min_trades=%d total_loss>=%.2f avg<=%.3f hard_block=%s",
            sorted(toxic),
            consec_losses,
            AMR_TOXIC_SYMBOL_MIN_TRADES,
            min_total_loss,
            AMR_TOXIC_SYMBOL_MAX_AVG_PNL_USD,
            AMR_TOXIC_SYMBOL_HARD_BLOCK,
        )
    _ctx.toxic_symbol_cache.clear()
    _ctx.toxic_symbol_cache.update(toxic)
    _ctx.toxic_symbol_cache_ts = now
    return set(_ctx.toxic_symbol_cache)


def _amr_blacklist() -> set:
    """AMR hard blacklist, merged with the base bot blacklist."""
    raw = os.getenv("AMR_SYMBOL_BLACKLIST", "ARB,TON,AAVE,1000PEPE")
    blocked = {s.strip().upper() for s in raw.split(",") if s.strip()}
    blocked.update(_engine.symbol_blacklist)
    blocked.update(_ctx.runtime_unsupported_symbols)
    if AMR_TOXIC_SYMBOL_HARD_BLOCK:
        blocked.update(_amr_toxic_symbol_quarantine())
    elif AMR_TOXIC_SYMBOL_TIGHTENING:
        # Refresh the cache for quality tightening without hard-blocking entries.
        _amr_toxic_symbol_quarantine()
    return blocked


def _amr_symbol_is_toxic(symbol: str) -> bool:
    base = _symbol_base(symbol)
    if not base:
        return False
    raw_manual = os.getenv("AMR_MANUAL_TIGHTENED_SYMBOLS", "SOL,NEAR,INJ")
    manual_tightened = {s.strip().upper() for s in raw_manual.split(",") if s.strip()}
    if base in manual_tightened:
        return True
    if not (AMR_TOXIC_SYMBOL_QUARANTINE and AMR_TOXIC_SYMBOL_TIGHTENING):
        return False
    return base in _amr_toxic_symbol_quarantine()


def _amr_mark_unsupported_symbol(symbol: str, reason: str) -> None:
    base = _symbol_base(symbol)
    if not base:
        return
    first_seen = base not in _ctx.runtime_unsupported_symbols
    _ctx.runtime_unsupported_symbols.add(base)
    if first_seen:
        _amr_save_unsupported_symbols()
    _apply_amr_symbol_cooldown(
        symbol,
        max(60.0, AMR_UNSUPPORTED_SYMBOL_COOLDOWN_MIN * 60),
        "unsupported_market",
    )
    logger.error("[AMR] %s marked unsupported persistently: %s", symbol, reason)


def _amr_markprice_age(symbol: str) -> float | None:
    try:
        ts = float(getattr(_engine.base, "markprice_ts", {}).get(symbol) or 0.0)
    except Exception:
        ts = 0.0
    if ts <= 0.0:
        return None
    return max(0.0, time.time() - ts)


def _amr_live_mark_price(symbol: str) -> tuple[float, float | None]:
    try:
        price = float(getattr(_engine.base, "markprice_cache", {}).get(symbol) or 0.0)
    except Exception:
        price = 0.0
    return price, _amr_markprice_age(symbol)


def _amr_trailing_context(symbol: str, side: str, data: dict, price: float, profit_atr: float, regime: str = "") -> dict:
    try:
        raw_z = float((data or {}).get("atr_zscore") or 0.0)
    except Exception:
        raw_z = 0.0
    z = min(max(raw_z, 0.0), max(0.0, AMR_TRAILING_ATR_ZSCORE_MAX))
    expansion = 1.0
    if AMR_TRAILING_ADAPTIVE_ATR_ENABLED:
        expansion = min(
            max(1.0 + z * AMR_TRAILING_ATR_ZSCORE_K, 1.0),
            max(1.0, AMR_TRAILING_ATR_MULT_MAX),
        )

    _profile = _get_regime_profile(regime)
    base_trail_mult = _profile.get("trailing_atr_mult", AMR_TRAILING_ATR_MULT)

    dist_vwap = _amr_signed_vwap_dist(data, price)
    try:
        rsi_htf = float((data or {}).get("rsi_htf") or 50.0)
    except Exception:
        rsi_htf = 50.0

    side_u = str(side or "").upper()
    is_exhaustion = (
        (side_u == "LONG" and (dist_vwap >= AMR_TRAILING_GEAR_EXHAUST_VWAP_DIST or rsi_htf >= AMR_TRAILING_GEAR_HTF_RSI_HIGH))
        or (side_u == "SHORT" and (dist_vwap <= -AMR_TRAILING_GEAR_EXHAUST_VWAP_DIST or rsi_htf <= AMR_TRAILING_GEAR_HTF_RSI_LOW))
    )
    if is_exhaustion:
        gear = "G3_EXHAUSTION_LOG_ONLY"
    elif profit_atr >= AMR_TRAILING_ACTIVATION_R:
        gear = "G2_TREND_RIDE"
    else:
        gear = "G1_BREAKEVEN"
    return {
        "gear": gear,
        "atr_zscore": raw_z,
        "expansion": expansion,
        "trail_mult": base_trail_mult * expansion,
        "dist_vwap": dist_vwap,
        "rsi_htf": rsi_htf,
    }


def _amr_log_trailing_gear(symbol: str, side: str, ctx: dict, price: float, entry: float, atr: float, profit_atr: float) -> None:
    if not AMR_TRAILING_GEAR_LOG_ENABLED:
        return
    now = time.time()
    prev_gear, prev_ts = _ctx.trailing_gear_log_state.get(symbol, ("", 0.0))
    gear = str(ctx.get("gear") or "")
    if gear == prev_gear and now - float(prev_ts or 0.0) < AMR_TRAILING_GEAR_LOG_MIN_SEC:
        return
    _ctx.trailing_gear_log_state[symbol] = (gear, now)
    logger.info(
        "[AMR TRAIL_GEAR] %s %s gear=%s z=%.2f expansion=%.2f trail_mult=%.2f dist_vwap=%.3f rsi_htf=%.1f profit_atr=%.2f mark=%.8g entry=%.8g atr=%.8g",
        symbol,
        side,
        gear,
        float(ctx.get("atr_zscore") or 0.0),
        float(ctx.get("expansion") or 1.0),
        float(ctx.get("trail_mult") or AMR_TRAILING_ATR_MULT),
        float(ctx.get("dist_vwap") or 0.0),
        float(ctx.get("rsi_htf") or 0.0),
        profit_atr,
        price,
        entry,
        atr,
    )


def _amr_adverse_entry_deviation(side: str, intended_price: float, live_price: float) -> float:
    if intended_price <= 0.0 or live_price <= 0.0:
        return 0.0
    side = side.upper()
    if side == "LONG":
        return max(0.0, (live_price - intended_price) / intended_price)
    if side == "SHORT":
        return max(0.0, (intended_price - live_price) / intended_price)
    return 0.0


def _amr_has_fresh_markprice(symbol: str) -> bool:
    if not AMR_REQUIRE_FRESH_MARKPRICE_FOR_ENTRY:
        return True
    age = _amr_markprice_age(symbol)
    return age is not None and age <= AMR_ENTRY_MARK_MAX_AGE_SEC


def _amr_parse_symbols(raw: str) -> list[str]:
    return _amr_dedupe_symbols(_engine.parse_symbols(raw))


def _amr_dedupe_symbols(symbols: list[str]) -> list[str]:
    seen = set()
    out = []
    for sym in symbols:
        if sym and sym not in seen:
            seen.add(sym)
            out.append(sym)
    return out


def _amr_set_symbols(symbols: list[str]) -> None:
    symbols = _amr_dedupe_symbols(symbols)
    old_symbols = list(_engine.symbols)
    _engine.set_symbols(symbols)
    
    # Clean up cached data for removed symbols to prevent memory leaks
    removed = [s for s in old_symbols if s not in symbols]
    if removed and hasattr(_engine, "base"):
        base = _engine.base
        for s in removed:
            # 1. Candles & Cache
            base._ohlcv_raw.pop(s, None)
            base._ohlcv_htf_raw.pop(s, None)
            base._ohlcv_macro_raw.pop(s, None)
            base.ohlcv_cache.pop(s, None)
            base.ohlcv_htf_cache.pop(s, None)
            base.ohlcv_macro_cache.pop(s, None)
            
            # 2. Indicators
            base.latest_indicators.pop(s, None)
            base.latest_indicators_htf.pop(s, None)
            base.latest_indicators_macro.pop(s, None)
            
            # 3. State & Streak counters
            base.symbol_locks.pop(s, None)
            base.cooldown_map.pop(s, None)
            base.partial_closed.pop(s, None)
            base._bad_rsi_count.pop(s, None)
            base._bad_rsi_skip.pop(s, None)
            base._sym_loss_streak.pop(s, None)
            base._sym_loss_cd_until.pop(s, None)
            base._bracket_sl_fail_streak.pop(s, None)


def _amr_core_symbol_set() -> set[str]:
    raw = AMR_CORE_SYMBOLS_RAW
    if raw:
        return set(_amr_parse_symbols(raw))
    return set()


def _amr_is_core_symbol(symbol: str) -> bool:
    core = _amr_core_symbol_set()
    return bool(core) and symbol in core


def _amr_state_position_symbols() -> list[str]:
    """Read persisted open positions before the legacy engine has loaded them."""
    path = os.path.join(_AMR_BOT_DIR, "positions_state.json")
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            return [str(sym) for sym, pos in data.items() if isinstance(pos, dict) and not pos.get("_closing")]
    except Exception as exc:
        logger.debug("[AMR UNIVERSE] persisted position pin failed: %s", exc)
    return []


def _amr_merge_universe(core: list[str], dynamic: list[str]) -> list[str]:
    """Keep open positions/Core symbols pinned while rotating dynamic candidates."""
    open_symbols = _amr_dedupe_symbols([*_engine.position_symbols(), *_amr_state_position_symbols()])
    pinned = _amr_dedupe_symbols([*open_symbols, *core])
    if len(pinned) >= AMR_DYNAMIC_MAX_SYMBOLS:
        return pinned
    room = AMR_DYNAMIC_MAX_SYMBOLS - len(pinned)
    rotating = [s for s in dynamic if s not in pinned]
    return _amr_dedupe_symbols([*pinned, *rotating[:room]])


def _amr_symbol_diff(old: list[str], new: list[str]) -> tuple[list[str], list[str]]:
    old_set, new_set = set(old), set(new)
    return [s for s in new if s not in old_set], [s for s in old if s not in new_set]


def _amr_jsonl_append(path: str, row: dict) -> None:
    row = dict(row)
    row.setdefault("ts", time.time())
    row.setdefault("dt", _dt.datetime.now(_dt.timezone.utc).isoformat())
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")


def _amr_recent_jsonl(path: str, limit: int = 5000) -> list[dict]:
    if not os.path.exists(path):
        return []
    try:
        with open(path, "r", encoding="utf-8", errors="ignore") as f:
            lines = f.readlines()[-limit:]
    except Exception:
        return []
    rows: list[dict] = []
    for line in lines:
        try:
            rows.append(json.loads(line))
        except Exception:
            continue
    return rows


def _amr_trade_ts(row: dict) -> float:
    for key in ("ts", "timestamp", "close_time", "closed_at", "dt"):
        val = row.get(key)
        if val is None:
            continue
        if isinstance(val, (int, float)):
            return float(val / 1000.0 if val > 4_000_000_000 else val)
        if isinstance(val, str):
            try:
                return float(val)
            except ValueError:
                pass
            try:
                return _dt.datetime.fromisoformat(val.replace("Z", "+00:00")).timestamp()
            except Exception:
                pass
    return 0.0


def _amr_dataset_index() -> tuple[set[str], list[dict]]:
    rows = [
        r for r in _amr_recent_jsonl(_AMR_DATASET_FILE, 12000)
        if r.get("outcome") in ("WIN", "LOSS")
        and (r.get("type") in ("executed", None, "") or "type" not in r)
    ]
    exit_ids = set()
    for row in rows:
        rec = row.get("recovery") if isinstance(row.get("recovery"), dict) else {}
        for val in (row.get("exit_order_id"), rec.get("exit_order_id")):
            if val:
                exit_ids.add(str(val))
    return exit_ids, rows


def _amr_dataset_has_close_near(rows: list[dict], symbol: str, ts: float, window_sec: float) -> bool:
    for row in rows:
        if row.get("symbol") != symbol:
            continue
        rts = _amr_trade_ts(row)
        if rts and abs(rts - ts) <= window_sec:
            return True
    return False


def _amr_order_ts(order: dict) -> float:
    raw = order.get("timestamp") or order.get("lastTradeTimestamp") or 0
    try:
        raw = float(raw)
    except Exception:
        raw = 0.0
    return raw / 1000.0 if raw > 4_000_000_000 else raw


def _amr_order_reduce_only(order: dict) -> bool:
    info = order.get("info") or {}
    value = info.get("reduceOnly", order.get("reduceOnly", False))
    return str(value).lower() == "true" or value is True


def _amr_order_filled(order: dict) -> float:
    try:
        return float(order.get("filled") or order.get("amount") or 0.0)
    except Exception:
        return 0.0


def _amr_order_price(order: dict) -> float:
    try:
        return float(order.get("average") or order.get("price") or 0.0)
    except Exception:
        return 0.0


def _amr_find_entry_order(orders: list[dict], close_order: dict) -> Optional[dict]:
    close_ts = _amr_order_ts(close_order)
    close_side = str(close_order.get("side") or "").lower()
    entry_side = "buy" if close_side == "sell" else "sell"
    close_amount = _amr_order_filled(close_order)
    candidates = []
    for order in orders:
        if str(order.get("status", "")).lower() not in ("closed", "filled"):
            continue
        if _amr_order_reduce_only(order):
            continue
        if str(order.get("side") or "").lower() != entry_side:
            continue
        ots = _amr_order_ts(order)
        if not ots or ots >= close_ts:
            continue
        amount = _amr_order_filled(order)
        if close_amount > 0 and amount > 0 and abs(amount - close_amount) / close_amount > 0.02:
            continue
        if _amr_order_price(order) <= 0:
            continue
        candidates.append(order)
    return max(candidates, key=_amr_order_ts) if candidates else None


def _amr_recovered_trade_row(symbol: str, entry_order: dict, close_order: dict) -> Optional[dict]:
    entry_price = _amr_order_price(entry_order)
    exit_price = _amr_order_price(close_order)
    amount = min(_amr_order_filled(entry_order), _amr_order_filled(close_order))
    if entry_price <= 0 or exit_price <= 0 or amount <= 0:
        return None
    side = "LONG" if str(entry_order.get("side") or "").lower() == "buy" else "SHORT"
    gross = (exit_price - entry_price) * amount if side == "LONG" else (entry_price - exit_price) * amount
    fee = (entry_price * amount * 0.0002) + (exit_price * amount * 0.0004)
    pnl = gross - fee
    entry_notional = entry_price * amount
    exit_notional = exit_price * amount
    leverage = float(AMR_LEVERAGE or 0)
    margin_usd = entry_notional / leverage if leverage > 0 else None
    exit_ts = _amr_order_ts(close_order)
    entry_ts = _amr_order_ts(entry_order)
    score_bucket = "unknown"
    execution = {
        "entry_price": round(entry_price, 10),
        "exit_price": round(exit_price, 10),
        "amount": round(amount, 10),
        "entry_notional": round(entry_notional, 8),
        "exit_notional": round(exit_notional, 8),
        "notional_usd": round(entry_notional, 8),
        "margin_usd": round(margin_usd, 8) if margin_usd is not None else None,
        "leverage": round(leverage, 4) if leverage > 0 else None,
        "gross_pnl": round(gross, 8),
        "fee": round(fee, 8),
        "fee_source": "estimated",
        "net_pnl": round(pnl, 8),
        "source": "auto_binance_closed_orders",
        "fills": None,
    }
    return {
        "schema_version": 5,
        "strategy": "AMR",
        "strategy_version": AMR_STRATEGY_VERSION,
        "ts": exit_ts,
        "dt": _dt.datetime.fromtimestamp(exit_ts, _dt.timezone.utc).isoformat(),
        "symbol": symbol,
        "side": side,
        "regime": _engine.current_regime,
        "type": "executed",
        "outcome": "WIN" if pnl > 0 else "LOSS",
        "target": 1 if pnl > 0 else 0,
        "pnl": round(pnl, 4),
        "exit_reason": "auto_reconciled",
        "raw_exit_reason": "auto_reconciled_external_close",
        "_exclude_from_scoring": True,
        "hold_minutes": round(max(0.0, exit_ts - entry_ts) / 60.0, 2),
        "pnl_pct": round(pnl / (entry_price * amount), 6),
        "pnl_r": 0.0,
        "entry_price": entry_price,
        "exit_price": exit_price,
        "amount": amount,
        "entry_notional": execution["entry_notional"],
        "exit_notional": execution["exit_notional"],
        "notional_usd": execution["notional_usd"],
        "margin_usd": execution["margin_usd"],
        "leverage": execution["leverage"],
        "gross_pnl": round(gross, 8),
        "fee": round(fee, 8),
        "fee_estimate": round(fee, 8),
        "fee_source": "estimated",
        "execution": execution,
        "features": {
            "strategy": "AMR",
            "strategy_version": AMR_STRATEGY_VERSION,
            "amr_entry_type": "auto_reconciled",
            "recovered_from_binance": True,
            "_exclude_from_scoring": True,
        },
        "score_bucket": score_bucket,
        "stop_quality": "manual_external_exit",
        "trailing_quality": "manual_external_exit",
        "post_trade_review": {
            "score_bucket": score_bucket,
            "stop_quality": "manual_external_exit",
            "trailing_quality": "manual_external_exit",
            "review_flags": ["auto_reconciled_from_binance_orders"],
        },
        "filters_applied": {
            "strategy": "AMR",
            "strategy_version": AMR_STRATEGY_VERSION,
            "hour_utc": _dt.datetime.fromtimestamp(exit_ts, _dt.timezone.utc).hour,
            "recovered_from_binance": True,
            "_exclude_from_scoring": True,
        },
        "recovery": {
            "source": "auto_binance_closed_orders",
            "entry_order_id": str(entry_order.get("id") or ""),
            "exit_order_id": str(close_order.get("id") or ""),
            "entry_dt": entry_order.get("datetime"),
            "exit_dt": close_order.get("datetime"),
            "fee_model": {"entry": 0.0002, "exit": 0.0004},
            "restored_at": _dt.datetime.now(_dt.timezone.utc).isoformat(),
        },
    }


def _amr_record_universe_audit(selected: list[str], core: list[str], scored: list[dict], candidates_count: int, event: str) -> None:
    score_by_symbol = {x.get("symbol"): x for x in scored}
    dynamic_selected = [s for s in selected if s not in set(core)]
    rows = []
    for rank, symbol in enumerate(selected, 1):
        item = score_by_symbol.get(symbol, {})
        rows.append({
            "rank": rank,
            "symbol": symbol,
            "source": "core_or_open" if symbol in core or symbol in _engine.position_symbols() else "dynamic",
            "quote_vol": round(float(item.get("quote_vol") or 0.0), 4),
            "spread_pct": round(float(item.get("spread_pct") or 0.0), 6),
            "atr_pct": round(float(item.get("atr_pct") or 0.0), 6),
            "pct_change": round(float(item.get("pct_change") or 0.0), 4),
            "score": round(float(item.get("score") or 0.0), 4),
        })
    _amr_jsonl_append(_AMR_UNIVERSE_AUDIT_FILE, {
        "event": event,
        "symbols": len(selected),
        "core": len(core),
        "dynamic": len(dynamic_selected),
        "candidates": candidates_count,
        "added_reason": rows,
    })


def _amr_log_blocked(symbol: str, side: str, reason: str) -> None:
    """Aggregate repetitive position-block logs; scan summary still carries exact counts."""
    key = f"{side}:{reason}"
    _ctx.block_log_summary[key] = _ctx.block_log_summary.get(key, 0) + 1
    now = time.time()
    if now - _ctx.block_log_last_flush < AMR_BLOCK_LOG_AGGREGATE_SEC:
        logger.debug("[AMR] %s %s blocked: %s", symbol, side, reason)
        return
    _ctx.block_log_last_flush = now
    parts = sorted(_ctx.block_log_summary.items(), key=lambda kv: kv[1], reverse=True)[:8]
    logger.info("[AMR BLOCKED SUMMARY] %s", " | ".join(f"{k}={v}" for k, v in parts))
    _ctx.block_log_summary.clear()


def _amr_quote_volume(ticker: dict) -> float:
    quote_vol = ticker.get("quoteVolume")
    if quote_vol is not None:
        return float(quote_vol or 0.0)
    last = float(ticker.get("last") or ticker.get("close") or 0.0)
    base_vol = float(ticker.get("baseVolume") or 0.0)
    return last * base_vol


def _amr_spread_pct(ticker: dict) -> float:
    bid = float(ticker.get("bid") or 0.0)
    ask = float(ticker.get("ask") or 0.0)
    if bid <= 0 or ask <= 0 or ask < bid:
        return 0.0
    return (ask - bid) / ((ask + bid) / 2.0) * 100.0


def _amr_atr_pct_from_ohlcv(raw: list, period: int = 14) -> float:
    if len(raw) < period + 1:
        return 0.0
    highs = np.array([float(c[2]) for c in raw[-period - 1:]], dtype=np.float64)
    lows = np.array([float(c[3]) for c in raw[-period - 1:]], dtype=np.float64)
    closes = np.array([float(c[4]) for c in raw[-period - 1:]], dtype=np.float64)
    tr = np.maximum(
        highs[1:] - lows[1:],
        np.maximum(np.abs(highs[1:] - closes[:-1]), np.abs(lows[1:] - closes[:-1])),
    )
    last = closes[-1]
    if last <= 0:
        return 0.0
    return float(np.mean(tr) / last)


async def _amr_select_dynamic_universe(apply: bool = True) -> Optional[list[str]]:
    """Build a watchlist: core/open-position symbols + top volatile liquid futures."""
    if not AMR_DYNAMIC_UNIVERSE:
        return None

    exchange = _engine.exchange
    if exchange is None:
        logger.warning("[AMR UNIVERSE] exchange unavailable, keeping static symbols")
        return None

    current_symbols = _engine.symbols
    core = _amr_parse_symbols(AMR_CORE_SYMBOLS_RAW) if AMR_CORE_SYMBOLS_RAW else current_symbols[:]
    blocked = _amr_blacklist()
    core = [s for s in core if _symbol_base(s) not in blocked]

    try:
        await asyncio.wait_for(exchange.load_markets(), timeout=10)
        tickers = await asyncio.wait_for(exchange.fetch_tickers(), timeout=12)
    except Exception as exc:
        logger.warning("[AMR UNIVERSE] ticker scan failed, keeping static symbols: %s", exc)
        return None

    markets = getattr(exchange, "markets", {}) or {}
    candidates = []
    for symbol, market in markets.items():
        try:
            if not symbol.endswith("/USDT:USDT"):
                continue
            if not market.get("swap") or not market.get("linear"):
                continue
            if market.get("active") is False:
                continue
            if _symbol_base(symbol) in blocked:
                continue
            ticker = tickers.get(symbol) or {}
            last = float(ticker.get("last") or ticker.get("close") or 0.0)
            if last < AMR_MIN_PRICE:
                continue
            quote_vol = _amr_quote_volume(ticker)
            spread_pct = _amr_spread_pct(ticker)
            pct_change = abs(float(ticker.get("percentage") or 0.0))
            if quote_vol > 0 and quote_vol < AMR_DYNAMIC_MIN_QUOTE_VOLUME:
                continue
            if spread_pct > 0 and spread_pct > AMR_DYNAMIC_MAX_SPREAD_PCT:
                continue
            candidates.append({
                "symbol": symbol,
                "quote_vol": quote_vol,
                "spread_pct": spread_pct,
                "pct_change": pct_change,
            })
        except Exception:
            continue

    candidates.sort(key=lambda x: (x["pct_change"], x["quote_vol"]), reverse=True)
    prefilter = candidates[:max(AMR_DYNAMIC_PREFILTER_N, AMR_DYNAMIC_TOP_N)]
    scored = []
    for item in prefilter:
        symbol = item["symbol"]
        try:
            raw = await asyncio.wait_for(
                exchange.fetch_ohlcv(symbol, _engine.timeframe, limit=60),
                timeout=4,
            )
            atr_pct = _amr_atr_pct_from_ohlcv(raw)
            if atr_pct < AMR_DYNAMIC_MIN_ATR_PCT or atr_pct > AMR_DYNAMIC_MAX_ATR_PCT:
                continue
            ohlcv_quote_vol = sum(float(c[5]) * float(c[4]) for c in raw[-24:]) if raw else 0.0
            quote_vol = item["quote_vol"] if item["quote_vol"] > 0 else ohlcv_quote_vol * 12.0
            if quote_vol < AMR_DYNAMIC_MIN_QUOTE_VOLUME:
                continue
            score = (
                item["pct_change"] * 2.0
                + min(quote_vol / 10_000_000.0, 25.0)
                + atr_pct * 1000.0
                - item["spread_pct"] * 20.0
            )
            scored.append({**item, "quote_vol": quote_vol, "atr_pct": atr_pct, "score": score})
            await asyncio.sleep(0.03)
        except Exception as exc:
            logger.debug("[AMR UNIVERSE] ATR probe failed %s: %s", symbol, exc)

    scored.sort(key=lambda x: x["score"], reverse=True)
    dynamic = [x["symbol"] for x in scored[:AMR_DYNAMIC_TOP_N]]
    selected = _amr_merge_universe(core, dynamic)
    if not selected:
        logger.warning("[AMR UNIVERSE] no dynamic symbols selected, keeping static symbols")
        return None

    if apply:
        _amr_set_symbols(selected)
    top_preview = ", ".join(
        f"{x['symbol']} atr={x['atr_pct']*100:.2f}% spr={x['spread_pct']:.3f}% vol={x['quote_vol']/1_000_000:.0f}M"
        for x in scored[:8]
    )
    logger.info(
        "[AMR UNIVERSE] selected %d symbols core=%d dynamic=%d candidates=%d | top: %s",
        len(selected), len(core), len(dynamic), len(candidates), top_preview
    )
    try:
        _amr_record_universe_audit(
            selected,
            core,
            scored[:AMR_DYNAMIC_TOP_N],
            len(candidates),
            "startup_select" if apply else "refresh_select",
        )
    except Exception as exc:
        logger.debug("[AMR UNIVERSE] audit write failed: %s", exc)
    return selected


async def _amr_warmup_symbol(symbol: str) -> bool:
    """Fetch initial candles/indicators for a symbol added after startup."""
    exchange = _engine.exchange
    if exchange is None:
        return False
    base = _engine.base
    try:
        tf = getattr(base, "TIMEFRAME", "5m")
        tf_htf = getattr(base, "TIMEFRAME_HTF", "15m")
        tf_macro = getattr(base, "TIMEFRAME_MACRO", "1h")
        raw = await asyncio.wait_for(exchange.fetch_ohlcv(symbol, tf, limit=200), timeout=8)
        raw_htf = await asyncio.wait_for(exchange.fetch_ohlcv(symbol, tf_htf, limit=200), timeout=8)
        raw_macro = await asyncio.wait_for(exchange.fetch_ohlcv(symbol, tf_macro, limit=200), timeout=8)

        insert = getattr(base, "_insert_candles")
        calc = getattr(base, "calculate_indicators")
        is_bad_rsi = getattr(base, "_is_bad_rsi")

        base.ohlcv_cache[symbol] = insert(base._ohlcv_raw[symbol], raw)
        base.ohlcv_htf_cache[symbol] = insert(base._ohlcv_htf_raw[symbol], raw_htf)
        base.ohlcv_macro_cache[symbol] = insert(base._ohlcv_macro_raw[symbol], raw_macro)

        ind = calc(base.ohlcv_cache[symbol])
        ind_htf = calc(base.ohlcv_htf_cache[symbol])
        ind_macro = calc(base.ohlcv_macro_cache[symbol])
        if ind and not is_bad_rsi(ind["rsi"]):
            ind["_updated_ts"] = time.time()
            base.latest_indicators[symbol] = ind
        else:
            logger.warning("[AMR UNIVERSE] warmup bad/flat data for %s", symbol)
            return False
        if ind_htf and not is_bad_rsi(ind_htf["rsi"]):
            ind_htf["_updated_ts"] = time.time()
            base.latest_indicators_htf[symbol] = ind_htf
        if ind_macro and not is_bad_rsi(ind_macro["rsi"]):
            ind_macro["_updated_ts"] = time.time()
            base.latest_indicators_macro[symbol] = ind_macro
        logger.info("[AMR UNIVERSE] warmed %s RSI=%.1f ATR=%.4f", symbol, ind["rsi"], ind["atr"])
        return True
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.warning("[AMR UNIVERSE] warmup failed %s: %s", symbol, exc)
        return False


async def _amr_refresh_open_position_market_data(symbol: str, reason: str = "state_audit") -> bool:
    """Refresh indicators for an open position without changing orders."""
    now = time.time()
    last = _ctx.open_position_rest_refresh_ts.get(symbol, 0.0)
    if now - last < AMR_OPEN_POSITION_REST_REFRESH_MIN_SEC:
        return False
    _ctx.open_position_rest_refresh_ts[symbol] = now

    try:
        _amr_refresh_base_indicator_from_ws(symbol, "5m")
        _amr_refresh_base_indicator_from_ws(symbol, "15m")
        ind = _engine.indicator(symbol) or {}
        ind_ts = float(ind.get("_updated_ts") or 0.0)
        fresh_age = time.time() - ind_ts if ind_ts else float("inf")
        if ind and fresh_age <= AMR_OPEN_POSITION_STALE_SEC:
            logger.info("[AMR DATA] restored %s indicators from WS reason=%s age=%.0fs", symbol, reason, fresh_age)
            return True

        ok = await _amr_warmup_symbol(symbol)
        if ok:
            logger.warning("[AMR DATA] restored %s indicators via REST reason=%s", symbol, reason)
        return bool(ok)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.warning("[AMR DATA] refresh failed %s reason=%s: %s", symbol, reason, exc)
        return False


async def _amr_warmup_added_symbols(symbols: list[str]) -> None:
    for symbol in symbols:
        await _amr_warmup_symbol(symbol)
        await asyncio.sleep(0.05)


def _sync_amr_daily_pnl_from_base() -> None:
    """Keep AMR RiskManager aligned with the base bot's persisted daily PnL."""
    try:
        _ctx.risk_manager.risk_state.daily_pnl = _engine.daily_pnl
    except Exception:
        pass


def _amr_daily_loss_limit_usd() -> float:
    limit = float(os.getenv("DAILY_LOSS_LIMIT", "0") or 0)
    if limit <= 0:
        limit = _ctx.risk_manager.deposit_usd * AMR_DAILY_STOP_PCT
    return abs(limit)


def _amr_csv_set(raw: str) -> set[str]:
    return {item.strip().upper() for item in raw.split(",") if item.strip()}


def _amr_recovery_mode() -> bool:
    if not AMR_RECOVERY_MODE_AUTO:
        return False
    daily_pnl = _engine.daily_pnl
    if daily_pnl < AMR_RECOVERY_DAILY_PNL_TRIGGER:
        return True
    history = _ctx.risk_manager.risk_state.trade_history
    if len(history) >= 8 and _ctx.risk_manager.risk_state.recent_win_rate < AMR_RECOVERY_WR_TRIGGER:
        return True
    return False


def _amr_quiet_relax_active() -> bool:
    last_signal = max(_ctx.last_entry_time.values(), default=_ctx.process_start_time)
    quiet_minutes = (time.time() - last_signal) / 60.0
    return quiet_minutes >= AMR_QUIET_RELAX_AFTER_MIN


def _daily_stats_reset():
    """Reset daily stats if new day"""
    now = time.time()
    current_date = int(now / 86400)  # Days since epoch
    
    if current_date > _ctx.daily_reset_time:
        _ctx.daily_reset_time = current_date
        _ctx.risk_manager.reset_daily_stats()
        logger.info("📅 DAILY_STATS_RESET")


def _log_signal_info(symbol: str, signal_info: Dict):
    """Cache and log signal info"""
    _ctx.signal_cache[symbol] = signal_info


def _amr_lifecycle(stage: str, symbol: str, side: str = "", **fields: Any) -> None:
    parts = [f"stage={stage}", f"symbol={symbol}"]
    if side:
        parts.append(f"side={side}")
    for key, value in fields.items():
        if value is None:
            continue
        if isinstance(value, float):
            parts.append(f"{key}={value:.6g}")
        else:
            parts.append(f"{key}={value}")
    logger.info("[AMR LIFE] %s", " ".join(parts))


def _compute_neutral_test_score(
    adx: float,
    rvol: float,
    atr_pct: float,
    macd_hist: float,
    ema20: float,
    ema50: float,
    structure: str,
) -> Tuple[int, List[str]]:
    """Heuristic score used only in NEUTRAL test mode when base score is 0."""
    score = 20
    reasons: List[str] = ["Neutral test base (+20)"]

    # Directional strength (ADX)
    if adx >= 60:
        score += 18
        reasons.append("ADX>=60 (+18)")
    elif adx >= 45:
        score += 12
        reasons.append("ADX>=45 (+12)")
    elif adx >= 35:
        score += 8
        reasons.append("ADX>=35 (+8)")

    # Activity / participation
    if rvol >= 1.5:
        score += 12
        reasons.append("RVOL>=1.5 (+12)")
    elif rvol >= 1.0:
        score += 8
        reasons.append("RVOL>=1.0 (+8)")
    elif rvol >= 0.6:
        score += 4
        reasons.append("RVOL>=0.6 (+4)")

    # Volatility sweet-spot in pct terms
    if 0.001 <= atr_pct <= 0.01:
        score += 10
        reasons.append("ATR in sweet-spot (+10)")
    elif atr_pct >= 0.0007:
        score += 5
        reasons.append("ATR acceptable (+5)")

    # Momentum agreement
    if abs(macd_hist) > 0:
        score += 7
        reasons.append("MACD momentum (+7)")

    ema_spread_pct = abs(ema20 - ema50) / max(ema50, 1e-9)
    if ema_spread_pct >= 0.001:
        score += 8
        reasons.append("EMA spread>=0.10% (+8)")
    elif ema_spread_pct >= 0.0005:
        score += 4
        reasons.append("EMA spread>=0.05% (+4)")

    if structure in ("BULLISH", "BEARISH"):
        score += 8
        reasons.append(f"Structure {structure} (+8)")

    return min(100, max(0, int(round(score)))), reasons


# ── Data-access helpers (WS-first, REST fallback) ──────────────────────────

def _get_candles_5m(symbol: str) -> List[Dict]:
    """Return closed 5m candles. Prefers WS state; falls back to base REST cache."""
    if _ws_market_state is not None:
        c = _ws_market_state.get_closed_candles(symbol, "5m")
        if c:
            return c
    return _candles_to_dict_list(_engine.ohlcv(symbol))


def _get_candles_15m(symbol: str) -> List[Dict]:
    """Return closed 15m candles. Prefers WS state; falls back to base REST cache."""
    if _ws_market_state is not None:
        c = _ws_market_state.get_closed_candles(symbol, "15m")
        if c:
            return c
    return _candles_to_dict_list(_engine.ohlcv_htf(symbol))


def _get_candles_1h(symbol: str) -> List[Dict]:
    """Return closed 1h candles from base macro cache."""
    base = _engine.base
    cache = getattr(base, "ohlcv_macro_cache", {}).get(symbol) or []
    return _candles_to_dict_list(cache)


def _amr_detect_cvd_divergence(symbol: str, tf: str, lookback: int = 15) -> Optional[str]:
    if _ws_market_state is None:
        return None
    try:
        # Use ONLY closed candles to avoid false divergences from live candle noise
        candles = _ws_market_state.get_closed_candles(symbol, tf)
        if len(candles) < lookback:
            return None

        # Slice the last lookback candles
        slice_candles = candles[-lookback:]
        lows = [float(c["low"]) for c in slice_candles]
        highs = [float(c["high"]) for c in slice_candles]
        cvds = [float(c.get("cvd", 0.0)) for c in slice_candles]

        # Find troughs (for Bullish Divergence)
        troughs = []
        for i in range(1, len(lows) - 1):
            if lows[i] < lows[i-1] and lows[i] <= lows[i+1]:
                troughs.append(i)

        if len(troughs) >= 2:
            i1 = troughs[-2]
            i2 = troughs[-1]
            # Require minimum 2-bar separation between troughs
            if i2 - i1 >= 2:
                # Price makes lower low, CVD makes higher low
                if lows[i2] < lows[i1] and cvds[i2] > cvds[i1]:
                    return "BULLISH"

        # Find peaks (for Bearish Divergence)
        peaks = []
        for i in range(1, len(highs) - 1):
            if highs[i] > highs[i-1] and highs[i] >= highs[i+1]:
                peaks.append(i)

        if len(peaks) >= 2:
            j1 = peaks[-2]
            j2 = peaks[-1]
            # Require minimum 2-bar separation between peaks
            if j2 - j1 >= 2:
                # Price makes higher high, CVD makes lower high
                if highs[j2] > highs[j1] and cvds[j2] < cvds[j1]:
                    return "BEARISH"
    except Exception as e:
        logger.debug("[AMR CVD] divergence detection failed for %s: %s", symbol, e)

    return None


def _get_funding_rate(symbol: str) -> float:
    if _ws_market_state is not None:
        return _ws_market_state.funding_rate.get(symbol, 0.0)
    return 0.0


def _get_mark_price(symbol: str, fallback: float = 0.0) -> float:
    """Return fresh mark price for exits/trailing, falling back to candle close."""
    try:
        base = _engine.base
        price = float(getattr(base, "markprice_cache", {}).get(symbol) or 0.0)
        ts = float(getattr(base, "markprice_ts", {}).get(symbol) or 0.0)
        if price > 0 and ts > 0 and time.time() - ts <= 10:
            return price
    except Exception:
        pass
    try:
        if _ws_market_state is not None:
            price = float(_ws_market_state.mark_price.get(symbol) or 0.0)
            if price > 0:
                return price
    except Exception:
        pass
    return float(fallback or 0.0)


def _get_spread_pct(symbol: str) -> float:
    if _ws_market_state is not None:
        tick = _ws_market_state.tick.get(symbol)
        if tick:
            return tick.spread_pct
    return 0.0


class _ScoreProxy:
    """Adapter: wraps existing ScoreResult into the interface expected by EntryDetector."""
    __slots__ = ("score", "side")

    def __init__(self, score: int, side: str):
        self.score = score
        # EntryDetector expects lowercase "long" | "short"
        self.side  = side.lower() if side else None


_REJECT_DEBUG_REASONS = {
    "already_in_position", "neutral_regime", "neutral_no_structure",
    "loss_cooldown", "global_loss_pause", "no_indicators",
    "no_15m_data", "no_5m_data",
}
_IMPORTANT_REJECT_REASONS = {"daily_stop"}
_IMPORTANT_REJECT_PREFIXES = ("exception:",)


def _reject_summary_key(reason: str) -> str:
    if not reason:
        return "unknown"
    head = reason.split(" ", 1)[0]
    head = head.split("(", 1)[0]
    if head.startswith("entry_detector:"):
        parts = head.split(":")
        if len(parts) >= 2:
            return f"entry_detector:{parts[1]}"
    return head.split(":", 1)[0]


def _json_safe(value: Any) -> Any:
    if isinstance(value, (np.integer,)):
        return int(value)
    if isinstance(value, (np.floating,)):
        return float(value)
    if isinstance(value, (np.ndarray,)):
        return value.tolist()
    return value


def _append_amr_shadow_event(event: Dict[str, Any]) -> None:
    if not AMR_SHADOW_LOG_ENABLED:
        return
    try:
        event = dict(event)
        event["ts"] = event.get("ts", time.time())
        event["dt"] = event.get("dt", _dt.datetime.now(_dt.timezone.utc).isoformat())
        event["strategy"] = event.get("strategy", "AMR")
        event["strategy_version"] = event.get("strategy_version", AMR_STRATEGY_VERSION)
        line = json.dumps(event, ensure_ascii=False, default=_json_safe)
        with open(AMR_SHADOW_LOG_FILE, "a", encoding="utf-8") as f:
            f.write(line + "\n")
            f.flush()
    except Exception as exc:
        logger.warning("[AMR] shadow log failed: %s", exc)


def _log_amr_check(
    symbol: str,
    decision: str,
    reason: str,
    regime: Optional[str] = None,
    adx: Optional[float] = None,
    structure: Optional[str] = None,
    side: Optional[str] = None,
    price: Optional[float] = None,
    atr_pct: Optional[float] = None,
    rvol: Optional[float] = None,
    score: Optional[float] = None,
    score_probe: Optional[float] = None,
):
    if decision == "REJECT":
        key = _reject_summary_key(reason)
        _ctx.scan_reject_summary[key] = _ctx.scan_reject_summary.get(key, 0) + 1

    important_reject = (
        decision == "REJECT"
        and (
            reason in _IMPORTANT_REJECT_REASONS
            or any(reason.startswith(prefix) for prefix in _IMPORTANT_REJECT_PREFIXES)
        )
    )

    # Routine rejects are still recorded in amr_shadow_signals.jsonl, but kept
    # out of INFO unless explicitly enabled for live debugging.
    if decision == "REJECT" and not AMR_VERBOSE_REJECT_LOGS and not important_reject:
        log_fn = logger.debug
    elif important_reject:
        log_fn = logger.warning
    else:
        log_fn = logger.info

    log_fn(
        "[AMR CHECK] %s decision=%s reason=%s regime=%s adx=%s struct=%s side=%s price=%s atr_pct=%s rvol=%s score=%s score_probe=%s",
        symbol,
        decision,
        reason,
        regime if regime is not None else "-",
        f"{adx:.2f}" if adx is not None else "-",
        structure if structure is not None else "-",
        side if side is not None else "-",
        f"{price:.4f}" if price is not None else "-",
        f"{atr_pct:.5f}" if atr_pct is not None else "-",
        f"{rvol:.2f}" if rvol is not None else "-",
        f"{score:.1f}" if score is not None else "-",
        f"{score_probe:.1f}" if score_probe is not None else "-",
    )
    d = _engine.indicator(symbol) or {}
    
    if important_reject or AMR_VERBOSE_REJECT_LOGS:
        _append_amr_shadow_event({
        "symbol": symbol,
        "base": _symbol_base(symbol),
        "decision": decision,
        "reason": reason,
        "side": side,
        "regime": regime,
        "base_regime": _engine.current_regime,
        "structure": structure,
        "adx": adx,
        "price": price,
        "atr_pct": atr_pct,
        "rvol": rvol,
        "score": score,
        "score_probe": score_probe,
        "daily_pnl": _engine.daily_pnl,
        "recovery_mode": _amr_recovery_mode() if "_ctx.risk_manager" in globals() else None,
        "quiet_relax": _amr_quiet_relax_active() if "_ctx.last_entry_time" in globals() else None,
        "filters": {
            "min_score": AMR_MIN_SCORE,
            "rvol_min": AMR_RVOL_MIN,
            "trend_adx_min": AMR_TREND_ADX_MIN,
            "long_recovery_min_score": AMR_LONG_RECOVERY_MIN_SCORE,
            "long_recovery_adx_min": AMR_LONG_RECOVERY_ADX_MIN,
            "long_recovery_rvol_min": AMR_LONG_RECOVERY_RVOL_MIN,
            "quiet_relax_after_min": AMR_QUIET_RELAX_AFTER_MIN,
        },
        "features": {
            "rsi": d.get("rsi"),
            "rsi_htf": d.get("rsi_htf"),
            "tick_delta": d.get("tick_delta"),
            "above_vwap": d.get("above_vwap"),
            "atr_zscore": d.get("atr_zscore"),
            "macd_hist": d.get("macd_hist"),
        },
    })


def _amr_to_base_regime(amr_regime: str) -> str:
    return {
        "TREND_BULL": "BULLISH",
        "TREND_BEAR": "BEARISH",
        "SIDEWAYS": "SIDEWAYS",
        "NEUTRAL": "SIDEWAYS",
    }.get(amr_regime, "SIDEWAYS")


# ═══════════════════════════════════════════════════════════════════════════
#  MAIN SIGNAL GENERATION
# ═══════════════════════════════════════════════════════════════════════════

async def _amr_monitor_positions():
    # Detect positions closed externally (exchange SL/TP) since last cycle
    _current_positions = set(_engine.position_symbols())
    _just_closed = _ctx.prev_positions - _current_positions
    for _sym in _just_closed:
        # Apply entry cooldown to prevent immediate re-entry after external close
        if _sym not in _ctx.last_entry_time or (time.time() - _ctx.last_entry_time.get(_sym, 0)) > AMR_ENTRY_COOLDOWN_MIN * 60:
            _ctx.last_entry_time[_sym] = time.time()
            logger.debug("[AMR] %s closed externally — entry cooldown applied", _sym)
    _ctx.prev_positions = _current_positions

    # Batch fetch all exchange positions once per cycle (saves REST calls)
    _exchange_positions_map = {}
    try:
        _raw_positions = await _engine.base.exchange.fetch_positions()
        for _rp in _raw_positions:
            _parsed = _engine.base.parse_exchange_position_row(_rp)
            if _parsed:
                _exchange_positions_map[_parsed["symbol"]] = _parsed
    except Exception as _fetch_err:
        logger.warning("[AMR] batch fetch_positions failed: %s", _fetch_err)

    for symbol, pos in _engine.list_positions():
        try:
            if pos.get("_closing"):
                continue
            if pos.get("_status") == "PENDING_LIMIT":
                continue
            live_pos = _exchange_positions_map.get(symbol)
            if not live_pos:
                if not _engine.has_position(symbol):
                    _ctx.exit_levels.pop(symbol, None)
                    _ctx.entry_price.pop(symbol, None)
                    _ctx.entry_atr.pop(symbol, None)
                    _ctx.entry_side.pop(symbol, None)
                    _ctx.trailing_sl.pop(symbol, None)
                    _ctx.trailing_activated.pop(symbol, None)
                    _ctx.prev_positions.discard(symbol)
                    continue
                cancel_orders = getattr(_engine.base, "cancel_symbol_orders", None)
                if callable(cancel_orders):
                    await cancel_orders(symbol)
                logger.warning("[AMR] %s no live exchange position — cancelled orders and recording external close", symbol)
                await _engine.close_trade(symbol, reason="manual_or_external_close")
                _ctx.exit_levels.pop(symbol, None)
                _ctx.entry_price.pop(symbol, None)
                _ctx.entry_atr.pop(symbol, None)
                _ctx.entry_side.pop(symbol, None)
                _ctx.trailing_sl.pop(symbol, None)
                _ctx.trailing_activated.pop(symbol, None)
                _ctx.prev_positions.discard(symbol)
                _apply_amr_symbol_cooldown(symbol, AMR_POST_WIN_COOLDOWN_MIN * 60, "manual_or_external_close")
                continue
            live_amount = float(live_pos.get("amount") or 0.0)
            live_entry = float(live_pos.get("entry_price") or 0.0)
            live_side = str(live_pos.get("side") or "").upper()
            synced_live_position = False
            synced_amount = False
            if live_side in ("LONG", "SHORT") and live_side != str(pos.get("side") or "").upper():
                pos["side"] = live_side
                synced_live_position = True
            if live_entry > 0 and abs(float(pos.get("entry_price") or 0.0) - live_entry) > max(live_entry * 0.000001, 1e-10):
                pos["entry_price"] = live_entry
                synced_live_position = True
            if live_amount > 0 and abs(float(pos.get("amount") or 0.0) - live_amount) > max(live_amount * 0.000001, 1e-9):
                pos["amount"] = live_amount
                synced_live_position = True
                synced_amount = True
            if synced_live_position:
                _engine.set_position(symbol, pos)
                _engine.save_positions()
                logger.warning(
                    "[AMR POS_SYNC] %s side=%s entry=%.8g amount=%.8g",
                    symbol, pos.get("side"), float(pos.get("entry_price") or 0.0), float(pos.get("amount") or 0.0),
                )
                trail_sl = float(pos.get("trail_sl") or 0.0)
                if synced_amount and trail_sl > 0:
                    _engine.update_exchange_sl_order(symbol, str(pos.get("side") or "").upper(), live_amount, trail_sl)
                    logger.warning("[AMR TRAIL] %s resubmitted SL after amount sync amount=%.8g sl=%.8g", symbol, live_amount, trail_sl)
            candles_5m = _get_candles_5m(symbol)
            if not candles_5m:
                continue
            candle_close = float(candles_5m[-1]["close"])
            current_price = _get_mark_price(symbol, candle_close)
            side = str(pos.get("side") or _ctx.entry_side.get(symbol) or "").upper()
            entry = float(pos.get("entry_price") or _ctx.entry_price.get(symbol) or current_price)
            amount = float(pos.get("amount") or 0.0)
            atr = float(_ctx.entry_atr.get(symbol) or 0.0)
            if atr <= 0 and len(candles_5m) >= 20:
                closes = np.array([c["close"] for c in candles_5m])
                highs = np.array([c["high"] for c in candles_5m])
                lows = np.array([c["low"] for c in candles_5m])
                atr = float(calculate_atr(highs, lows, closes, period=14))
            if side not in ("LONG", "SHORT") or entry <= 0 or atr <= 0:
                continue

            _d = _engine.indicator(symbol) or {}
            pnl_usd = (current_price - entry) * amount if side == "LONG" else (entry - current_price) * amount
            if AMR_HARD_CAP_ENABLED:
                # ATR-normalised hard cap: 1R = initial SL distance in USD
                # Protects against fixed-USD bias across different volatility assets (BTC vs LINK vs SOL)
                if atr > 0 and amount > 0:
                    _one_r = atr * AMR_SL_ATR_MULT * amount
                    _hard_cap_threshold = -(_one_r * AMR_MAX_LOSS_R)
                else:
                    _hard_cap_threshold = -AMR_MAX_LOSS_USD  # fallback when ATR unavailable
            if AMR_HARD_CAP_ENABLED and pnl_usd < _hard_cap_threshold:
                await _engine.close_trade(symbol, reason="hard_cap_sl")
                _ctx.trailing_sl.pop(symbol, None)
                _ctx.trailing_activated.pop(symbol, None)
                _ctx.entry_price.pop(symbol, None)
                _ctx.entry_atr.pop(symbol, None)
                _ctx.entry_side.pop(symbol, None)
                continue

            if (AMR_DYNAMIC_SL_ENABLED or AMR_USE_TRAILING_STOP) and symbol not in _ctx.trailing_sl:
                # Адаптивный множитель ATR на основе atr_zscore:
                # При нормальной волатильности (zscore 0-1) стоп слишком узкий — расширяем
                # Данные: zscore норм → -14.5 USDT, zscore высокий → +10.4 USDT
                _atr_zscore = float(_d.get("atr_zscore") or 0.0)
                if _atr_zscore < 0:
                    _sl_mult = AMR_SL_ATR_MULT * 1.5   # тихий рынок — стоп шире чтобы не выбивало шумом
                elif _atr_zscore < 1.0:
                    _sl_mult = AMR_SL_ATR_MULT * 1.3   # нормальная волатильность — немного шире
                else:
                    _sl_mult = AMR_SL_ATR_MULT          # высокая ATR — стандартный множитель
                _ctx.trailing_sl[symbol] = entry - atr * _sl_mult if side == "LONG" else entry + atr * _sl_mult
                _ctx.trailing_activated[symbol] = False
                logger.debug(f"[AMR DYNAMIC SL] {symbol} {side} atr_zscore={_atr_zscore:.2f} sl_mult={_sl_mult:.1f} sl={_ctx.trailing_sl[symbol]:.4f}")

            if AMR_USE_TRAILING_STOP and symbol in _ctx.trailing_sl:
                profit_move = current_price - entry if side == "LONG" else entry - current_price
                profit_atr = profit_move / atr if atr > 0 else 0.0
                try:
                    safe_regime = _get_detector(symbol, "15m").last_regime
                except Exception:
                    safe_regime = pos.get("regime") or "UNKNOWN"
                trail_ctx = _amr_trailing_context(symbol, side, _d, current_price, profit_atr, regime=safe_regime)
                if profit_move >= atr * AMR_TRAILING_ACTIVATION_R:
                    _ctx.trailing_activated[symbol] = True
                if _ctx.trailing_activated.get(symbol):
                    trail_mult = float(trail_ctx.get("trail_mult") or AMR_TRAILING_ATR_MULT)
                    if profit_atr > 1.5:
                        tightening = max(0.4, 1.0 - (profit_atr - 1.5) * 0.2)
                        trail_mult = trail_mult * tightening
                    
                    min_fee_buffer = current_price * 0.0012
                    be_buffer = max(atr * AMR_BREAKEVEN_BUFFER_ATR, min_fee_buffer)
                    if side == "LONG":
                        new_sl = current_price - atr * trail_mult
                        new_sl = max(new_sl, entry + be_buffer) # Breakeven enforcement
                        _ctx.trailing_sl[symbol] = max(_ctx.trailing_sl[symbol], new_sl)
                        trail_updated = float(pos.get("trail_sl") or 0.0) < _ctx.trailing_sl[symbol]
                    else:
                        new_sl = current_price + atr * trail_mult
                        new_sl = min(new_sl, entry - be_buffer) # Breakeven enforcement
                        _ctx.trailing_sl[symbol] = min(_ctx.trailing_sl[symbol], new_sl)
                        current_trail = float(pos.get("trail_sl") or 0.0)
                        trail_updated = current_trail == 0.0 or current_trail > _ctx.trailing_sl[symbol]
                    if trail_updated:
                        pos["trail_sl"] = _ctx.trailing_sl[symbol]
                        pos["sl"] = _ctx.trailing_sl[symbol]
                        _engine.set_position(symbol, pos)
                        _engine.save_positions()
                        _engine.update_exchange_sl_order(symbol, side, amount, _ctx.trailing_sl[symbol])
                        _amr_log_trailing_gear(symbol, side, trail_ctx, current_price, entry, atr, profit_atr)
                        logger.info(
                            "[AMR TRAIL] %s %s mark=%.6g entry=%.6g atr=%.6g sl=%.6g mult=%.2f z=%.2f gear=%s",
                            symbol,
                            side,
                            current_price,
                            entry,
                            atr,
                            _ctx.trailing_sl[symbol],
                            trail_mult,
                            float(trail_ctx.get("atr_zscore") or 0.0),
                            trail_ctx.get("gear"),
                        )
        except Exception as e:
            logger.warning("[AMR] monitor position error %s: %s", symbol, e)  # FIX: elevated debug->warning


class AmrStrategy:
    name = "AMR"
    async def scan_signals(self, target_symbol: Optional[str] = None) -> None:
        await _scanner.run_scan_loop(target_symbol=target_symbol)

_amr_strategy: Strategy = cast(Strategy, AmrStrategy())
_base.monitor_positions = _tracker.monitor_loop
_base.STRATEGY = _amr_strategy
_base.scan_signals = _scanner.run_scan_loop

def _install_strategy_adapter(strategy: Strategy) -> None:
    if not callable(getattr(strategy, "scan_signals", None)):
        raise RuntimeError("Strategy adapter missing scan_signals()")
    _engine.install_strategy_scan(strategy.scan_signals)
    logger.info("[AMR] Strategy adapter installed: %s", getattr(strategy, "name", type(strategy).__name__))

_install_strategy_adapter(_amr_strategy)



# ═══════════════════════════════════════════════════════════════════════════
#  WEBSOCKET ENGINE CALLBACKS
# ═══════════════════════════════════════════════════════════════════════════

async def _on_candle_close_amr(symbol: str, tf: str, candle):
    """
    Вызывается WebSocketEngine при закрытии каждой свечи.
    5m: запускает скан только по этому символу (реальное время).
    15m: обновляет кэш режима.
    """
    try:
        # Пропускаем исторические свечи из REST warmup.
        # open_time в миллисекундах; разрешаем максимум 2 периода отставания.
        _tf_seconds = {"5m": 300, "15m": 900}.get(tf, 300)
        _candle_age_s = (time.time() * 1000 - candle.open_time) / 1000
        if _candle_age_s > _tf_seconds * 2:
            return  # историческая свеча из warmup — не сканируем

        if tf == "5m":
            # Скан только одного символа — без итерации по всем
            _amr_refresh_base_indicator_from_ws(symbol, "5m")
            if _engine.has_position(symbol):
                return  # уже в позиции — мониторинг через _amr_monitor_positions
            # Запускаем полный скан — он сам отфильтрует остальные символы
            # через latest_indicators и candles кэш который уже обновлён WS движком
            await _scanner.run_scan_loop(target_symbol=symbol)
        elif tf == "15m":
            # Обновляем детектор режима для этого символа
            _amr_refresh_base_indicator_from_ws(symbol, "15m")
            candles_15m = _get_candles_15m(symbol)
            if len(candles_15m) >= 50:
                detector = _get_detector(symbol, "15m")
                detector.detect(candles_15m)
    except asyncio.CancelledError:
        raise
    except Exception as _e:
        logger.debug("[AMR] _on_candle_close_amr error %s %s: %s", symbol, tf, _e)


async def _on_stop_hunt_amr(symbol: str, direction: str, vol: float, avg: float):
    """WebSocketEngine stop-hunt alert → force-close position if open."""
    if os.getenv("AMR_STOP_HUNT_ENABLED", "false").lower() in ("false", "0", "no", "off"):
        return
    if not _engine.has_position(symbol):
        return
    pos = _engine.get_position(symbol)
    if not pos:
        return

    if pos.get("_status") == "PENDING_LIMIT":
        logger.warning(
            "⚠️ [AMR] STOP HUNT %s dir=%s while PENDING_LIMIT → cancelling entry limit order cleanly",
            symbol, direction
        )
        try:
            limit_order_id = pos.get("order_id")
            if limit_order_id:
                await _engine.base.exchange.cancel_order(limit_order_id, symbol)
        except Exception as _ce:
            logger.debug(f"[AMR] Failed to cancel pending limit order {symbol} on stop hunt: {_ce}")
        
        drop_fn = getattr(_engine.base, "drop_local_position_state", None)
        if callable(drop_fn):
            drop_fn(symbol, f"stop_hunt_pending_{direction}")
        else:
            _engine.base.positions.pop(symbol, None)
        _engine.save_positions()
        return

    logger.warning(
        "⚠️ STOP HUNT %s dir=%s vol=%.2f avg=%.2f → attempting force close",
        symbol, direction, vol, avg,
    )
    try:
        await _engine.close_trade(symbol, reason=f"stop_hunt_{direction}")
    except Exception as _e:
        logger.error("stop_hunt close failed %s: %s", symbol, _e)


async def _on_order_update_amr(event: dict):
    """
    WebSocketEngine order-update from User Data Stream.
    Sync base module positions dict so it reflects actual exchange state.
    """
    order = event.get("o", {})
    sym    = order.get("s", "")
    status = order.get("X", "")   # FILLED, CANCELED, etc.
    side   = order.get("S", "")   # BUY | SELL
    otype  = order.get("o", "")   # MARKET, LIMIT, etc.
    reduce = order.get("R", False) # reduce-only flag

    if status == "FILLED" and sym:
        logger.info("[AMR WS] Order filled: %s %s %s (reduce=%s)", sym, side, otype, reduce)
        # Update WS market state position tracking
        if _ws_market_state is not None:
            try:
                if reduce:
                    _ws_market_state.set_position(sym, None)
                else:
                    pos_side = "long" if side == "BUY" else "short"
                    _ws_market_state.set_position(sym, pos_side)
            except Exception as exc:
                logger.error("[AMR WS] failed to update position for %s: %s", sym, exc)

        # --- REAL-TIME POSITION SYNC TO LEGACY ENGINE ---
        try:
            if reduce:
                # Position closed by SL/TP or exit order -> Drop state immediately
                drop_fn = getattr(_engine.base, "drop_local_position_state", None)
                if callable(drop_fn):
                    logger.info("[AMR WS] Position closed via fill for %s — dropping local state", sym)
                    drop_fn(sym, "ws_order_filled_reduce")
                    _engine.save_positions()
            else:
                # Entry limit order filled -> Transition PENDING_LIMIT to OPEN
                pos = _engine.get_position(sym)
                if pos and pos.get("_status") == "PENDING_LIMIT" and status == "FILLED":
                    event_order_id = str(order.get("i") or "")
                    local_order_id = str(pos.get("order_id") or "")
                    if event_order_id == local_order_id or not local_order_id:
                        logger.info("[AMR WS] PENDING_LIMIT %s entry order %s filled — updating status to OPEN", sym, event_order_id)
                        pos["_status"] = "OPEN"
                        fill_price = float(order.get("L") or order.get("ap") or 0.0)
                        if fill_price > 0:
                            pos["entry_price"] = fill_price
                            pos["size_usd"] = round(fill_price * pos["amount"], 4)
                        _engine.set_position(sym, pos)
                        _engine.save_positions()
                        
                        try:
                            sl_price = float(pos.get("sl") or 0.0)
                            tp_price = float(pos.get("tp") or 0.0)
                            if sl_price > 0 or tp_price > 0:
                                pos_side = pos.get("side", "LONG") if getattr(_engine.base, "POSITION_MODE_HEDGED", False) else "BOTH"
                                reprotect_params = {
                                    "stopLoss":   {"triggerPrice": sl_price},
                                    "takeProfit": {"triggerPrice": tp_price},
                                    "positionSide": pos_side,
                                }
                                logger.info(f"🛡️ [AMR WS] Placing immediate SL/TP bracket orders for filled limit order {sym} (SL={sl_price:.4f}, TP={tp_price:.4f})...")
                                await _engine.base._apply_bracket_orders(
                                    sym, pos.get("side", "LONG"), pos["amount"], reprotect_params
                                )
                        except Exception as _be:
                            logger.error(f"❌ [AMR WS] Failed to place immediate SL/TP on limit fill for {sym}: {_be}")
        except Exception as exc:
            logger.error("[AMR WS] failed to update legacy position status for %s: %s", sym, exc)


def _on_markprice_amr(symbol: str, mark_price: float):
    """Bridge AMR WebSocket mark prices into the legacy trailing-stop cache."""
    if mark_price <= 0:
        return
    try:
        _engine.base.markprice_cache[symbol] = float(mark_price)
        if hasattr(_engine.base, "markprice_ts"):
            _engine.base.markprice_ts[symbol] = time.time()
    except Exception:
        pass


def _on_tick_amr(symbol: str, tick: Any):
    """Bridge AMR bookTicker into the legacy execution guard cache."""
    try:
        bid = float(getattr(tick, "bid", 0.0) or 0.0)
        ask = float(getattr(tick, "ask", 0.0) or 0.0)
        if bid <= 0 or ask <= 0 or ask < bid:
            return
        _engine.base.book_bid_cache[symbol] = bid
        _engine.base.book_ask_cache[symbol] = ask
        _engine.base.book_ticker_ts[symbol] = time.time()

        # Compute and cache L1 orderbook imbalance and legacy bid/ask ratio
        bid_qty = float(getattr(tick, "bid_qty", 0.0) or 0.0)
        ask_qty = float(getattr(tick, "ask_qty", 0.0) or 0.0)
        
        # Legacy ratio bv / av
        _engine.base.orderbook_cache[symbol] = bid_qty / ask_qty if ask_qty > 0 else 1.0
        
        # EMA-smoothed L1 OBI to reduce tick-level noise
        _OBI_EMA_ALPHA = 0.05  # ~20 ticks effective window
        if (bid_qty + ask_qty) > 0:
            raw_obi = (bid_qty - ask_qty) / (bid_qty + ask_qty)
            prev_obi = _engine.base.obi_cache.get(symbol, 0.0)
            _engine.base.obi_cache[symbol] = _OBI_EMA_ALPHA * raw_obi + (1 - _OBI_EMA_ALPHA) * prev_obi
        else:
            _engine.base.obi_cache[symbol] = 0.0
    except Exception as exc:
        logger.debug("[AMR WS] tick bridge failed %s: %s", symbol, exc)


# ═══════════════════════════════════════════════════════════════════════════
#  INIT NEW ENGINES
# ═══════════════════════════════════════════════════════════════════════════

def _seed_ws_positions() -> None:
    if _ws_market_state is None:
        return
    for symbol, pos in _engine.list_positions():
        try:
            side = str(pos.get("side") or "").lower()
            if side in ("long", "short"):
                _ws_market_state.set_position(symbol, side)
        except Exception as exc:
            logger.debug("[AMR] WS position seed failed %s: %s", symbol, exc)


def _init_ws_engine() -> bool:
    """Create a WebSocketEngine for the current EngineContext symbols."""
    global _ws_engine, _ws_market_state
    if not _HAS_WS_ENGINE:
        return False
    try:
        _ws_engine = WebSocketEngine(
            symbols         = _engine.symbols,
            api_key         = os.getenv("BINANCE_API_KEY", ""),
            api_secret      = os.getenv("BINANCE_API_SECRET", ""),
            on_candle_close = _on_candle_close_amr,
            on_stop_hunt    = _on_stop_hunt_amr,
            on_order_update = _on_order_update_amr,
            on_tick         = _on_tick_amr,
            on_markprice    = _on_markprice_amr,
        )
        _ws_market_state = _ws_engine.state
        _seed_ws_positions()
        # FIX: health-check Rust exec at startup so operator knows if it is reachable
        _rust_hc_addr = os.getenv("EXEC_GRPC_ADDR", "127.0.0.1:50051")
        try:
            import grpc as _grpc_hc  # type: ignore
            from rust_exec_shadow_client import _get_or_create_channel, _load_grpc_stubs as _lgs
            _hc_pb2, _hc_pb2_grpc = _lgs(logger)
            if _hc_pb2 and _hc_pb2_grpc:
                _hc_ch = _get_or_create_channel(_rust_hc_addr, _grpc_hc)
                _hc_stub = _hc_pb2_grpc.ExecutionServiceStub(_hc_ch)
                _hc_r = _hc_stub.Health(_hc_pb2.HealthRequest(), timeout=2.0)
                logger.info("[AMR] Rust exec healthy: version=%s addr=%s", _hc_r.version, _rust_hc_addr)
            else:
                logger.warning("[AMR] Rust exec stubs not loaded - orders use REST fallback")
        except Exception as _hc_e:
            logger.warning("[AMR] Rust exec unreachable at startup (%s) - orders use REST fallback", _hc_e)
        logger.info("[AMR] WebSocketEngine initialised (%d symbols)", len(_engine.symbols))
        return True
    except Exception as _e:
        logger.warning("[AMR] WebSocketEngine init failed: %s", _e)
        _ws_engine = None
        _ws_market_state = None
        return False


def _init_new_engines():
    """Initialise ScoringEngine and WebSocketEngine instances if available."""

    if _HAS_SCORING_ENGINE:
        try:
            _ctx.scoring_eng = ScoringEngine()
            logger.info("[AMR] ScoringEngine initialised")
        except Exception as _e:
            logger.warning("[AMR] ScoringEngine init failed: %s", _e)

    _init_ws_engine()


# ═══════════════════════════════════════════════════════════════════════════
#  ENTRY POINT
# ═══════════════════════════════════════════════════════════════════════════

async def _amr_heartbeat():
    """Периодический лог каждые 30 сек — бот жив, статус позиций."""
    import datetime
    while not _shutdown_requested:
        try:
            for _ in range(30):
                if _shutdown_requested:
                    break
                await asyncio.sleep(1)
            
            if _shutdown_requested:
                break

            open_pos = _engine.position_symbols()
            daily_pnl = _engine.daily_pnl
            equity = _engine.equity
            now_str = _dt.datetime.now(_dt.timezone.utc).strftime("%H:%M:%S")
            logger.info(
                "💓 [HEARTBEAT] %s UTC | scan=%d pos=%s(%d) daily_pnl=%s equity=%s",
                now_str,
                _ctx.scan_counter,
                open_pos if open_pos else "none",
                len(open_pos),
                f"{daily_pnl:.4f}" if daily_pnl is not None else "n/a",
                f"{equity:.2f}" if equity is not None else "n/a",
            )
            # import tracemalloc
            # if tracemalloc.is_tracing():
            #     snapshot = tracemalloc.take_snapshot()
            #     top_stats = snapshot.statistics('lineno')
            #     logger.info("[MEM LEAK HUNT] Top 10 memory consumers:")
            #     for stat in top_stats[:10]:
            #         logger.info(f"[MEM LEAK HUNT] {stat}")
        except asyncio.CancelledError:
            break
        except Exception as _e:
            logger.debug("[heartbeat] error: %s", _e)


async def _amr_ws_supervisor():
    """Run WebSocketEngine and recreate it when the dynamic universe changes."""
    global _ws_engine, _ws_market_state
    while not _shutdown_requested:
        if _ws_engine is None and not _init_ws_engine():
            await asyncio.sleep(5)
            continue

        engine = _ws_engine
        ws_task = asyncio.create_task(engine.start())
        restart_task = None
        if _ctx.ws_restart_event is not None:
            restart_task = asyncio.create_task(_ctx.ws_restart_event.wait())

        wait_set = [ws_task]
        if restart_task is not None:
            wait_set.append(restart_task)


        done, pending = await asyncio.wait(wait_set, return_when=asyncio.FIRST_COMPLETED)

        if restart_task is not None and restart_task in done and _ctx.ws_restart_event is not None:
            _ctx.ws_restart_event.clear()
            logger.warning("[AMR UNIVERSE] restarting WebSocketEngine with %d symbols", len(_engine.symbols))
            try:
                await engine.stop()
            except Exception as exc:
                logger.debug("[AMR UNIVERSE] old WS stop failed: %s", exc)
            if not ws_task.done():
                ws_task.cancel()
                await asyncio.gather(ws_task, return_exceptions=True)
            
            # --- FIX: Cancel and clean up all other pending tasks (including dump_task) ---
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            
            # Force GC and clear engine references to prevent massive memory spikes
            # during dynamic universe refresh
            engine = None
            _ws_engine = None
            _ws_market_state = None
            import gc
            gc.collect()
            
            _init_ws_engine()
            continue

        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)

        if _shutdown_requested:
            break
        result = None
        if ws_task in done:
            try:
                result = ws_task.result()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("[AMR] WebSocketEngine stopped with error: %s", exc)
        logger.warning("[AMR] WebSocketEngine exited (%s), restarting in 5s", result)
        await asyncio.sleep(5)


async def _amr_dynamic_universe_refresh_loop():
    """Refresh dynamic trading symbols without restarting the full bot process."""
    if not (AMR_DYNAMIC_UNIVERSE and AMR_DYNAMIC_REFRESH_ENABLED):
        return

    interval = max(60.0, AMR_DYNAMIC_REFRESH_MIN * 60.0)
    logger.info("[AMR UNIVERSE] hot refresh enabled every %.1f min", interval / 60.0)
    while not _shutdown_requested:
        await asyncio.sleep(interval)
        if _shutdown_requested:
            break
        try:
            old_symbols = _engine.symbols
            selected = await asyncio.wait_for(
                _amr_select_dynamic_universe(apply=False),
                timeout=AMR_DYNAMIC_SCAN_TIMEOUT_SEC,
            )
            if not selected:
                continue
            added, removed = _amr_symbol_diff(old_symbols, selected)
            if not added and not removed:
                logger.info("[AMR UNIVERSE] refresh: unchanged (%d symbols)", len(selected))
                continue

            if added:
                await _amr_warmup_added_symbols(added)
            _amr_set_symbols(selected)
            logger.warning(
                "[AMR UNIVERSE] refresh applied symbols=%d added=%s removed=%s",
                len(selected),
                added[:12] if added else "none",
                removed[:12] if removed else "none",
            )
            if _ctx.ws_restart_event is not None:
                _ctx.ws_restart_event.set()
        except asyncio.CancelledError:
            raise
        except asyncio.TimeoutError:
            logger.warning("[AMR UNIVERSE] refresh timeout %.0fs, keeping current symbols", AMR_DYNAMIC_SCAN_TIMEOUT_SEC)
        except Exception as exc:
            logger.warning("[AMR UNIVERSE] refresh failed: %s", exc)


async def _amr_state_audit_loop():
    """Compact position protection audit. Observability only; no order changes."""
    if not AMR_STATE_AUDIT_ENABLED:
        return

    interval = max(15.0, AMR_STATE_AUDIT_INTERVAL_SEC)
    logger.info("[AMR STATE] audit enabled every %.0fs", interval)
    while not _shutdown_requested:
        await asyncio.sleep(interval)
        if _shutdown_requested:
            break
        try:
            fetch_sl_tp = getattr(_engine.base, "_fetch_algo_sl_tp", None)
            trigger_price = getattr(_engine.base, "_algo_trigger_price", None)
            open_positions = _engine.list_positions()
            local_all_symbols = {s for s, p in open_positions}
            local_open_symbols = {s for s, p in open_positions if p.get("_status") != "PENDING_LIMIT"}
            exchange_positions = []
            exchange_symbols = set()
            exchange_error = ""
            try:
                raw_positions = await asyncio.wait_for(_engine.exchange.fetch_positions(), timeout=12)
                parse_row = getattr(_engine.base, "parse_exchange_position_row", None)
                for raw_pos in raw_positions or []:
                    parsed = parse_row(raw_pos) if callable(parse_row) else None
                    if parsed:
                        sym = parsed.get("symbol")
                        if sym:
                            exchange_symbols.add(sym)
                            exchange_positions.append(sym)
                        continue

                    info = raw_pos.get("info") or {}
                    amount = float(info.get("positionAmt") or raw_pos.get("contracts") or 0.0)
                    if abs(amount) > 0:
                        sym = raw_pos.get("symbol") or info.get("symbol")
                        if sym:
                            exchange_symbols.add(sym)
                            exchange_positions.append(sym)
            except Exception as exc:
                exchange_error = f"{type(exc).__name__}: {exc}"

            exchange_only = sorted(exchange_symbols - local_all_symbols)
            local_only = sorted(local_open_symbols - exchange_symbols) if exchange_symbols else []
            pending_limit_filled = sorted((exchange_symbols & local_all_symbols) - local_open_symbols)

            if AMR_AUDIT_RECONCILE_EXCHANGE_ONLY and (exchange_only or local_only or pending_limit_filled):
                now_audit = time.time()
                active_mismatch_keys = {
                    *{f"exchange_only:{s}" for s in exchange_only},
                    *{f"local_only:{s}" for s in local_only},
                    *{f"pending_filled:{s}" for s in pending_limit_filled},
                }
                for key in list(_ctx.audit_mismatch_counts):
                    if key not in active_mismatch_keys:
                        _ctx.audit_mismatch_counts.pop(key, None)
                for key in active_mismatch_keys:
                    _ctx.audit_mismatch_counts[key] = _ctx.audit_mismatch_counts.get(key, 0) + 1

                max_mismatch_count = max(_ctx.audit_mismatch_counts.values() or [0])
                if (
                    max_mismatch_count >= max(1, AMR_AUDIT_RECONCILE_AFTER)
                    and now_audit - _ctx.audit_reconcile_ts >= max(30.0, AMR_AUDIT_RECONCILE_MIN_SEC)
                ):
                    reconcile_positions = getattr(_engine.base, "reconcile_positions", None)
                    if callable(reconcile_positions):
                        try:
                            logger.warning(
                                "[AMR STATE_AUDIT] recurring position mismatch exchange_only=%s local_only=%s — running reconcile",
                                exchange_only,
                                local_only,
                            )
                            await asyncio.wait_for(reconcile_positions(), timeout=45)
                            _ctx.audit_reconcile_ts = time.time()
                        except Exception as exc:
                            logger.warning("[AMR STATE_AUDIT] reconcile failed after mismatch: %s", exc)

            stale_market_data = []
            protected = 0
            mismatches = []
            unprotected = []
            synced_from_exchange = []
            for symbol, pos in open_positions:
                if pos.get("_closing"):
                    continue
                async with _engine.base.symbol_locks[symbol]:
                    if not _engine.has_position(symbol):
                        continue
                    pos = _engine.get_position(symbol)
                    if pos.get("_closing"):
                        continue
                    needs_market_refresh = False
                    symbol_stale_notes = []
                    try:
                        ind = _engine.indicator(symbol) or {}
                        ind_ts = float(ind.get("_updated_ts") or 0.0)
                        mark_ts = float(getattr(_engine.base, "markprice_ts", {}).get(symbol) or 0.0)
                        now = time.time()
                        if not ind:
                            symbol_stale_notes.append(f"{symbol}:no_indicator")
                            needs_market_refresh = True
                        elif ind_ts and now - ind_ts > AMR_OPEN_POSITION_STALE_SEC:
                            symbol_stale_notes.append(f"{symbol}:indicator_stale={now - ind_ts:.0f}s")
                            needs_market_refresh = True
                        elif not ind_ts:
                            symbol_stale_notes.append(f"{symbol}:indicator_no_ts")
                            needs_market_refresh = True
                        if mark_ts and now - mark_ts > 15:
                            symbol_stale_notes.append(f"{symbol}:mark_stale={now - mark_ts:.0f}s")
                        elif not mark_ts:
                            symbol_stale_notes.append(f"{symbol}:no_markprice")
                    except Exception as exc:
                        symbol_stale_notes.append(f"{symbol}:freshness_error:{type(exc).__name__}")
                        needs_market_refresh = True
                    if needs_market_refresh:
                        refreshed = await _amr_refresh_open_position_market_data(symbol, reason="state_audit")
                        if refreshed:
                            symbol_stale_notes = []
                            try:
                                ind = _engine.indicator(symbol) or {}
                                ind_ts = float(ind.get("_updated_ts") or 0.0)
                                mark_ts = float(getattr(_engine.base, "markprice_ts", {}).get(symbol) or 0.0)
                                now = time.time()
                                if not ind:
                                    symbol_stale_notes.append(f"{symbol}:no_indicator")
                                elif ind_ts and now - ind_ts > AMR_OPEN_POSITION_STALE_SEC:
                                    symbol_stale_notes.append(f"{symbol}:indicator_stale={now - ind_ts:.0f}s")
                                elif not ind_ts:
                                    symbol_stale_notes.append(f"{symbol}:indicator_no_ts")
                                if mark_ts and now - mark_ts > 15:
                                    symbol_stale_notes.append(f"{symbol}:mark_stale={now - mark_ts:.0f}s")
                                elif not mark_ts:
                                    symbol_stale_notes.append(f"{symbol}:no_markprice")
                            except Exception as exc:
                                symbol_stale_notes.append(f"{symbol}:freshness_recheck_error:{type(exc).__name__}")
                    stale_market_data.extend(symbol_stale_notes)
                    local_sl = float(pos.get("sl") or 0.0)
                    local_tp = float(pos.get("tp") or 0.0)
                    has_exchange_protection = False
                    exchange_sl = 0.0
                    exchange_tp = 0.0

                    if callable(fetch_sl_tp) and callable(trigger_price):
                        try:
                            sl_orders, tp_orders = await asyncio.wait_for(fetch_sl_tp(symbol), timeout=8)
                            exchange_sl = float(trigger_price(sl_orders[0])) if sl_orders else 0.0
                            exchange_tp = float(trigger_price(tp_orders[0])) if tp_orders else 0.0
                            has_exchange_protection = exchange_sl > 0 and exchange_tp > 0
                        except Exception as exc:
                            mismatches.append(f"{symbol}:audit_error:{type(exc).__name__}")
                            continue
                    else:
                        has_exchange_protection = local_sl > 0 and local_tp > 0

                    if has_exchange_protection:
                        protected += 1
                    else:
                        unprotected.append(symbol)
                        continue

                    if exchange_sl > 0 and exchange_tp > 0:
                        sl_diff = abs(exchange_sl - local_sl)
                        tp_diff = abs(exchange_tp - local_tp)
                        sl_tol = max(exchange_sl * 0.0002, 5e-6)
                        tp_tol = max(exchange_tp * 0.0002, 5e-6)
                        if sl_diff > sl_tol or tp_diff > tp_tol:
                            side = str(pos.get("side") or "").upper()
                            exchange_sl_more_protective = (
                                (side == "LONG" and exchange_sl >= local_sl) or
                                (side == "SHORT" and (local_sl <= 0 or exchange_sl <= local_sl))
                            )
                            if exchange_sl_more_protective:
                                pos["sl"] = exchange_sl
                                pos["tp"] = exchange_tp
                                _engine.set_position(symbol, pos)
                                _engine.save_positions()
                                synced_from_exchange.append(symbol)
                            else:
                                mismatches.append(
                                    f"{symbol}:local_sl={local_sl:.6g}/ex_sl={exchange_sl:.6g},"
                                    f"local_tp={local_tp:.6g}/ex_tp={exchange_tp:.6g}"
                                )

            level = logger.warning if mismatches or unprotected or exchange_only or local_only or exchange_error or stale_market_data else logger.info
            details = [
                *mismatches[:3],
                *[f"{s}:no_exchange_sl_tp" for s in unprotected[:3]],
                *[f"{s}:exchange_only" for s in exchange_only[:3]],
                *[f"{s}:local_only" for s in local_only[:3]],
                *[f"{s}:synced_from_exchange" for s in synced_from_exchange[:3]],
                *stale_market_data[:3],
            ]
            if exchange_error:
                details.append(f"exchange_audit_error:{exchange_error}")
            level(
                "[AMR STATE_AUDIT] positions=%d exchange=%d protected=%d mismatch=%d unprotected=%d pnl=%.4f details=%s",
                len(open_positions),
                len(exchange_symbols),
                protected,
                len(mismatches),
                len(unprotected),
                _engine.daily_pnl,
                "; ".join(details) or "ok",
            )
            try:
                _amr_jsonl_append(_AMR_STATE_AUDIT_FILE, {
                    "event": "state_audit",
                    "local_positions": [s for s, _ in open_positions],
                    "exchange_positions": sorted(exchange_positions),
                    "exchange_only": exchange_only[:20],
                    "local_only": local_only[:20],
                    "exchange_error": exchange_error,
                    "protected": protected,
                    "mismatches": mismatches[:20],
                    "unprotected": unprotected[:20],
                    "synced_from_exchange": synced_from_exchange[:20],
                    "stale_market_data": stale_market_data[:20],
                    "daily_pnl": _engine.daily_pnl,
                })
            except Exception as exc:
                logger.debug("[AMR STATE_AUDIT] json write failed: %s", exc)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[AMR STATE_AUDIT] failed: %s", exc)


async def _amr_trade_reconciliation_repair_loop():
    """Recover missing executed trades from Binance closed orders.

    This is accounting repair only: it appends missing rows to the dashboard
    dataset and writes an audit trail. It does not open/close positions and it
    does not change signal logic.
    """
    if not AMR_RECONCILE_REPAIR_ENABLED:
        return

    interval = max(120.0, AMR_RECONCILE_REPAIR_MIN * 60.0)
    logger.info("[AMR RECON] repair enabled every %.1f min", interval / 60.0)
    while not _shutdown_requested:
        for _ in range(int(interval)):
            if _shutdown_requested:
                break
            await asyncio.sleep(1)
            
        if _shutdown_requested:
            break
        exchange = _engine.exchange
        if exchange is None:
            continue
        try:
            exit_ids, dataset_rows = _amr_dataset_index()
            since_ms = int((time.time() - AMR_RECONCILE_LOOKBACK_HOURS * 3600.0) * 1000)
            symbols = _amr_dedupe_symbols([*_engine.symbols, *_engine.position_symbols()])
            repaired = []
            checked = 0
            for symbol in symbols:
                try:
                    orders = await asyncio.wait_for(exchange.fetch_closed_orders(symbol, since=since_ms, limit=30), timeout=8)
                except Exception as exc:
                    logger.debug("[AMR RECON] fetch closed orders failed %s: %s", symbol, exc)
                    continue
                checked += 1
                for close_order in orders:
                    if str(close_order.get("status", "")).lower() not in ("closed", "filled"):
                        continue
                    if not _amr_order_reduce_only(close_order):
                        continue
                    exit_id = str(close_order.get("id") or "")
                    exit_ts = _amr_order_ts(close_order)
                    if not exit_id or exit_id in exit_ids or not exit_ts:
                        continue
                    if _amr_dataset_has_close_near(dataset_rows, symbol, exit_ts, AMR_RECONCILE_CLOSE_MATCH_SEC):
                        continue
                    entry_order = _amr_find_entry_order(orders, close_order)
                    if not entry_order:
                        continue
                    row = _amr_recovered_trade_row(symbol, entry_order, close_order)
                    if not row:
                        continue
                    _amr_jsonl_append(_AMR_DATASET_FILE, row)
                    exit_ids.add(exit_id)
                    dataset_rows.append(row)
                    repaired.append({
                        "symbol": symbol,
                        "side": row["side"],
                        "pnl": row["pnl"],
                        "entry_order_id": row["recovery"]["entry_order_id"],
                        "exit_order_id": row["recovery"]["exit_order_id"],
                    })
            _amr_jsonl_append(_AMR_RECON_AUDIT_FILE, {
                "event": "trade_repair_scan",
                "checked_symbols": checked,
                "repaired": repaired,
                "lookback_hours": AMR_RECONCILE_LOOKBACK_HOURS,
            })
            if repaired:
                logger.warning("[AMR RECON] repaired %d missing trade records: %s", len(repaired), repaired[:5])
            else:
                logger.info("[AMR RECON] ok: checked=%d missing=0", checked)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[AMR RECON] repair failed: %s", exc)


def _amr_rotate_backups(prefix: str) -> None:
    try:
        files = sorted(
            (os.path.join(_AMR_BACKUP_DIR, f) for f in os.listdir(_AMR_BACKUP_DIR) if f.startswith(prefix)),
            key=os.path.getmtime,
            reverse=True,
        )
        for old in files[AMR_STATE_BACKUP_KEEP:]:
            try:
                os.remove(old)
            except Exception:
                pass
    except Exception:
        pass


def _amr_backup_state_files() -> list[str]:
    os.makedirs(_AMR_BACKUP_DIR, exist_ok=True)
    stamp = _dt.datetime.now(_dt.timezone.utc).strftime("%Y%m%d_%H%M%S")
    made = []
    for name in ("positions_state.json", "pnl_state.json", "training_dataset.jsonl"):
        src = os.path.join(_AMR_BOT_DIR, name)
        if not os.path.exists(src):
            continue
        dst = os.path.join(_AMR_BACKUP_DIR, f"{name}.{stamp}.bak")
        shutil.copy2(src, dst)
        made.append(dst)
        _amr_rotate_backups(f"{name}.")
    return made


async def _amr_state_backup_loop():
    """Periodic state snapshots for post-incident recovery."""
    if not AMR_STATE_BACKUP_ENABLED:
        return
    interval = max(300.0, AMR_STATE_BACKUP_MIN * 60.0)
    logger.info("[AMR BACKUP] state backup enabled every %.1f min", interval / 60.0)
    while not _shutdown_requested:
        for _ in range(int(interval)):
            if _shutdown_requested:
                break
            await asyncio.sleep(1)
            
        if _shutdown_requested:
            break
        try:
            made = _amr_backup_state_files()
            _amr_jsonl_append(_AMR_RECON_AUDIT_FILE, {
                "event": "state_backup",
                "files": [os.path.basename(x) for x in made],
            })
            logger.info("[AMR BACKUP] saved %d state files", len(made))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[AMR BACKUP] failed: %s", exc)


async def amr_main():
    """
    Main entry-point.
    - If websocket_engine is available: starts WebSocketEngine alongside base main().
      WS provides real-time candle data; base main() handles REST polling, order
      management, PnL tracking, Telegram notifications, etc.
    - If only entry_detector / scoring_engine are present: starts normally and
      the new modules are used inside scan_signals_amr().
    - If none of the new modules are present: identical to original behaviour.
    """
    global _shutdown_requested
    _amr_apply_base_runtime_config()
    _amr_load_persistent_cooldowns()
    try:
        await asyncio.wait_for(_amr_select_dynamic_universe(), timeout=AMR_DYNAMIC_SCAN_TIMEOUT_SEC)
    except asyncio.TimeoutError:
        logger.warning("[AMR UNIVERSE] startup scan timeout %.0fs, keeping current symbols", AMR_DYNAMIC_SCAN_TIMEOUT_SEC)
    _init_new_engines()
    _ctx.ws_restart_event = asyncio.Event()

    if _ws_engine is not None:
        logger.info("[AMR] Mode: WebSocket real-time + base REST polling")
        try:
            async def _run_base_main():
                _retries = 0
                _max_retries = 3
                while not _shutdown_requested:
                    try:
                        await _engine.run_main()
                        # Normal exit (shutdown) — stop loop
                        logger.warning("[AMR] engine main exited normally (scan_counter=%d)", _ctx.scan_counter)
                        break
                    except asyncio.CancelledError:
                        logger.info("[AMR] engine main cancelled (shutdown)")
                        raise
                    except Exception as _exc:
                        _retries += 1
                        logger.critical("[AMR] engine main CRASHED (#%d/%d): %s",
                                        _retries, _max_retries, _exc, exc_info=True)
                        if _retries >= _max_retries or _shutdown_requested:
                            logger.critical("[AMR] engine main max retries reached — giving up")
                            break
                        _wait = min(30, 5 * _retries)
                        logger.warning("[AMR] Restarting engine main in %ds...", _wait)
                        await asyncio.sleep(_wait)

            tasks = [
                asyncio.create_task(_amr_ws_supervisor()),
                asyncio.create_task(_run_base_main()),
                asyncio.create_task(_amr_heartbeat()),
                asyncio.create_task(_amr_dynamic_universe_refresh_loop()),
                asyncio.create_task(_amr_state_audit_loop()),
                asyncio.create_task(_amr_trade_reconciliation_repair_loop()),
                asyncio.create_task(_amr_state_backup_loop()),
            ]
            
            # Monitor shutdown flag and cancel tasks if requested
            async def _monitor_shutdown():
                while not _shutdown_requested:
                    await asyncio.sleep(0.5)
                logger.warning("[AMR] Shutdown requested — cancelling tasks...")
                for task in tasks:
                    if not task.done():
                        task.cancel()
            
            monitor_task = asyncio.create_task(_monitor_shutdown())
            tasks.append(monitor_task)
            
            await asyncio.gather(*tasks, return_exceptions=True)
        except asyncio.CancelledError:
            logger.info("[AMR] Tasks cancelled during shutdown")
            raise
    else:
        # WebSocket unavailable at runtime — refuse to run in REST-only mode
        logger.critical("[AMR] WebSocket engine not initialised — refusing to start in REST-only mode. Check websocket_engine.py.")
        raise SystemExit(1)


if __name__ == "__main__":
    # ── Single-instance lock ──────────────────────────────────────────────
    import sys, atexit
    _PID_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".bot.lock")
    _lock_fh = open(_PID_FILE, "w")
    
    # Platform-specific file locking
    if sys.platform != "win32":
        import fcntl
        try:
            fcntl.flock(_lock_fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("[AMR Bot] ❌ Another instance is already running. Exiting.")
            raise SystemExit(1)
        atexit.register(lambda: (fcntl.flock(_lock_fh, fcntl.LOCK_UN), _lock_fh.close()))
    else:
        # Windows: simple check if file exists
        _lock_fh.write(str(os.getpid()))
        _lock_fh.flush()
        atexit.register(lambda: _lock_fh.close())
    
    _lock_fh.write(str(os.getpid()))
    _lock_fh.flush()
    # ─────────────────────────────────────────────────────────────────────

    # ── Require WebSocket engine ──────────────────────────────────────────
    if not _HAS_WS_ENGINE:
        print("[AMR Bot] ❌ websocket_engine.py not found — cannot start without WebSocket.")
        raise SystemExit(1)
    # ─────────────────────────────────────────────────────────────────────

    print(f"[AMR Bot] Starting ADAPTIVE MOMENTUM–REVERSION v3.3-final")
    print(f"[AMR Bot] Strategy: Dual-level regime + BOS/ChoCh + Score≥70 + TP1/TP2/TP3")
    print(f"[AMR Bot] Min score: {AMR_MIN_SCORE} | RVOL min: {AMR_RVOL_MIN} | Leverage: {AMR_LEVERAGE}x")
    print(f"[AMR Bot] Symbols: {len(_engine.symbols)}")
    print(f"[AMR Bot] Base size: ${AMR_SIZE_USD_BASE} | Daily stop: -${_amr_daily_loss_limit_usd():.2f}")
    print(f"[AMR Bot] scoring_engine:  {'✓' if _HAS_SCORING_ENGINE else '✗ (not found)'}")
    print(f"[AMR Bot] entry_detector:  {'✓' if _HAS_ENTRY_DETECTOR else '✗ (not found)'}")
    print(f"[AMR Bot] websocket_engine:{'✓' if _HAS_WS_ENGINE else '✗ (not found)'}")
    
    # ── Signal handlers for graceful shutdown ──────────────────────────────────
    import signal as _signal_module
    _shutdown_event = None
    
    def _get_shutdown_event():
        """Get or create shutdown event in the event loop."""
        return asyncio.get_event_loop().create_future()
    
    def _handle_shutdown_signal(signum, frame):
        """Handle SIGTERM/SIGINT and request graceful shutdown."""
        logger.warning(f"[AMR Bot] Received signal {signum}, requesting graceful shutdown...")
        # In async context, we'll check this flag in the main loop
        global _shutdown_requested
        _shutdown_requested = True
    
    _shutdown_requested = False
    _signal_module.signal(_signal_module.SIGTERM, _handle_shutdown_signal)
    _signal_module.signal(_signal_module.SIGINT, _handle_shutdown_signal)
    # ────────────────────────────────────────────────────────────────────────────
    
    try:
        asyncio.run(amr_main())
    except KeyboardInterrupt:
        logger.info("[AMR Bot] Stopped by user")
    except asyncio.CancelledError:
        logger.info("[AMR Bot] Shutdown cancelled")
