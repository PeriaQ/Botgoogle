import asyncio
import time
import logging
import os
from typing import Any

from amr_context import AmrBotContext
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
                    logger.info(f"[DEBUG] {sym}: regime={regime_result.regime} adx={regime_result.adx:.1f} bos={regime_result.bos} struct={regime_result.structure}")

        _scan_passed_regime  = 0
        _scan_passed_score   = 0
        _scan_signals        = 0
        _scan_regime_summary: dict[str, int] = {}
        if target_symbol is None:
            self.ctx.scan_reject_summary = {}
    
        # DEBUG: Log number of symbols at start
        if self.ctx.scan_counter == 1:
            logger.info(f"[DEBUG] SYMBOLS={self.engine.symbols[:3]} len={len(self.engine.symbols)}")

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
                    daily_stop=_amr_risk_manager.check_daily_stop(),
                    loss_pause=_amr_risk_manager.is_in_loss_pause(),
                    daily_pnl=_amr_risk_manager.risk_state.daily_pnl,
                )
                _decision = build_amr_decision(
                    symbol,
                    MarketSnapshot(
                        symbol=symbol,
                        has_position=self.engine.has_position(symbol),
                        loss_cooldown=(
                            symbol in _amr_position_manager.loss_cooldowns
                            and time.time() < _amr_position_manager.loss_cooldowns[symbol]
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
                            _amr_risk_manager.risk_state.daily_pnl,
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
                    logger.info(f"[DEBUG-REGIME] {symbol}: regime={regime} adx={adx:.1f} struct={structure} NEUTRAL_TEST={AMR_ALLOW_NEUTRAL_TEST} ADX_MIN={AMR_NEUTRAL_ADX_MIN}")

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

                # --- ENTRY CONDITIONS BY REGIME ---
                entry_valid = False
                side = None
                bb_info = {"exited_upper": False, "exited_lower": False, "returned_inside": False}

                if regime.startswith("TREND"):
                    # TREND: EMA20 vs EMA50 + breakout/retest (primary)
                    # OR: fresh 15m BOS in trend direction with strong ADX (alternative)
                    _bos_dir = getattr(regime_result, "bos_direction", None)
                    _bos_adx_ok = adx >= AMR_BOS_MIN_ADX
                    if regime == "TREND_BULL":
                        _ema_ok = ema20 > ema50 and check_breakout_or_retest(closes_5m, highs_5m, lows_5m, ema20, "LONG", atr)
                        _bos_ok = bos and _bos_dir == "BULL" and _bos_adx_ok
                        if _ema_ok or _bos_ok:
                            entry_valid = True
                            side = "LONG"
                            if _bos_ok and not _ema_ok:
                                logger.info("[AMR] %s LONG via BOS trigger (adx=%.1f bos_dir=%s)", symbol, adx, _bos_dir)
                    elif regime == "TREND_BEAR":
                        _ema_ok = ema20 < ema50 and check_breakout_or_retest(closes_5m, highs_5m, lows_5m, ema20, "SHORT", atr)
                        _bos_ok = bos and _bos_dir == "BEAR" and _bos_adx_ok
                        if _ema_ok or _bos_ok:
                            entry_valid = True
                            side = "SHORT"
                            if _bos_ok and not _ema_ok:
                                logger.info("[AMR] %s SHORT via BOS trigger (adx=%.1f bos_dir=%s)", symbol, adx, _bos_dir)

                elif regime == "SIDEWAYS":
                    # SIDEWAYS: price exited BB and came back inside
                    bb_info = check_bb_exit_reentry(closes_5m, period=20, std_dev=2.0)
                    # Блок ранних SIDEWAYS входов: 13/24 быстрых стопов происходят в SIDEWAYS
                    # Ложный BB выход в начале свечи — ждём подтверждения минимум 2 минуты
                    _candle_age_min = (time.time() % 300) / 60  # секунды в текущей 5m свече → минуты
                    if _candle_age_min < 2.0:  # первые 2 минуты свечи — пропускаем
                        logger.debug(f"[AMR] {symbol} SIDEWAYS entry blocked: candle too young ({_candle_age_min:.1f} мин)")
                        entry_valid = False
                    elif (bb_info["exited_upper"] or bb_info["exited_lower"]) and bb_info["returned_inside"]:
                        from signal_generator_v3 import calculate_bollinger_bands
                        upper, middle, lower = calculate_bollinger_bands(closes_5m, period=20, std_dev=2.0)
                        # Цена вышла вверх и вернулась внутрь BB → SHORT (продаём от верхней границы)
                        if bb_info["exited_upper"] and price < upper and price > middle:
                            side = "SHORT"
                            entry_valid = True
                        # Цена вышла вниз и вернулась внутрь BB → LONG (покупаем от нижней границы)
                        elif bb_info["exited_lower"] and price > lower and price < middle:
                            side = "LONG"
                            entry_valid = True
                        else:
                            logger.debug(f"[AMR] {symbol} SIDEWAYS: no clean BB reentry (price={price:.4f} upper={upper:.4f} middle={middle:.4f} lower={lower:.4f})")

                # Test-mode fallback: in NEUTRAL allow EMA/MACD directional entry.
                if (not entry_valid) and regime == "NEUTRAL" and AMR_RELAXED_ENTRY_TEST:
                    if ema20 > ema50 and float(macd_hist) >= 0:
                        entry_valid = True
                        side = "LONG"
                    elif ema20 < ema50 and float(macd_hist) <= 0:
                        entry_valid = True
                        side = "SHORT"

                # Additional relaxed fallback for testing:
                # if no strict pattern was found, allow directional momentum entry.
                if (not entry_valid) and AMR_RELAXED_ENTRY_TEST:
                    ema_spread_pct = abs(ema20 - ema50) / price if price > 0 else 0.0
                    if ema_spread_pct >= 0.0005 and abs(float(macd_hist)) > 0:
                        side = "LONG" if ema20 > ema50 else "SHORT"
                        entry_valid = True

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

                if side == "LONG" and regime in ("BEARISH", "STRONG_BEARISH"):
                    logger.debug(f"[AMR] {symbol} LONG blocked in {regime} regime (counter-trend filter)")
                    _log_amr_check(symbol, "REJECT", "long_against_bearish_regime", regime, adx, structure, side, price, atr / price, rvol, None, score_probe)
                    continue
                if side == "SHORT" and regime in ("BULLISH", "STRONG_BULLISH", "TREND_BULL"):
                    logger.debug(f"[AMR] {symbol} SHORT blocked in {regime} regime (counter-trend filter)")
                    _log_amr_check(symbol, "REJECT", "short_against_bullish_regime", regime, adx, structure, side, price, atr / price, rvol, None, score_probe)
                    continue

                # Фильтр tick_delta: не входить против импульса крупных игроков
                # Данные: LONG при delta<-0.2 → WR 19% (-5.6 USDT), SHORT при delta>+0.2 → симметрично
                _tick_delta = _amr_tick_delta(symbol, d)
                if side == "LONG" and _tick_delta < -0.2:
                    logger.debug(f"[AMR] {symbol} LONG blocked: tick_delta={_tick_delta:.3f} < -0.2 (against sell pressure)")
                    _log_amr_check(symbol, "REJECT", f"tick_delta_contra(delta={_tick_delta:.2f})", regime, adx, structure, side, price, atr / price, rvol, None, score_probe)
                    continue
                if side == "SHORT" and _tick_delta > 0.2:
                    logger.debug(f"[AMR] {symbol} SHORT blocked: tick_delta={_tick_delta:.3f} > +0.2 (against buy pressure)")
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
                if _HAS_SCORING_ENGINE and _amr_scoring_eng is not None and regime != "NEUTRAL":
                    try:
                        score_result_new = _amr_scoring_eng.score(
                            symbol        = symbol,
                            candles_5m    = candles_5m,
                            regime_result = regime_result,
                            funding_rate  = _get_funding_rate(symbol),
                            spread_pct    = _get_spread_pct(symbol),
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
                if side == "LONG" and regime in ("BEARISH", "STRONG_BEARISH", "TREND_BEAR"):
                    _log_amr_check(symbol, "REJECT", "final_long_against_bearish_regime", regime, adx, structure, side, price, atr / price, rvol, final_score, score_probe)
                    continue
                if AMR_BLOCK_BEARISH_STRUCTURE_LONG and side == "LONG" and str(structure).upper() == "BEARISH":
                    _log_amr_check(symbol, "REJECT", "long_against_bearish_structure", regime, adx, structure, side, price, atr / price, rvol, final_score, score_probe)
                    continue
                if side == "SHORT" and regime in ("BULLISH", "STRONG_BULLISH", "TREND_BULL"):
                    _log_amr_check(symbol, "REJECT", "final_short_against_bullish_regime", regime, adx, structure, side, price, atr / price, rvol, final_score, score_probe)
                    continue

                # --- POSITION MANAGEMENT CHECK ---
                can_open, reason = _amr_can_open_position(symbol, side, regime)
                if not can_open:
                    _amr_log_blocked(symbol, side, str(reason))
                    _log_amr_check(symbol, "REJECT", f"position_block:{reason}", regime, adx, structure, side, price, atr / price, rvol, final_score, score_probe)
                    continue

                # --- SCORE THRESHOLD ---
                required_score = AMR_MIN_SCORE
                if regime == "NEUTRAL" and AMR_ALLOW_NEUTRAL_TEST:
                    required_score = AMR_MIN_SCORE_NEUTRAL_TEST
                required_rvol = AMR_RVOL_MIN_TEST if AMR_RELAXED_ENTRY_TEST else AMR_RVOL_MIN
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
                if not validate_entry_frequency(symbol, _amr_last_entry_time, AMR_ENTRY_COOLDOWN_MIN):
                    logger.info(f"[AMR] {symbol} in entry cooldown (last={_amr_last_entry_time.get(symbol, 0):.0f})")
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
                _log_amr_check(symbol, "CANDIDATE", "amr_filters_passed", regime, adx, structure, side, price, atr / price, rvol, final_score, score_probe)

                # Calculate risk
                risk_pct = _amr_risk_manager.get_risk_per_trade(final_score, _amr_risk_manager.risk_state.recent_win_rate)
                risk_usd = _amr_risk_manager.deposit_usd * risk_pct

                # Size reduction for high ATR
                size_multiplier = 1.0
                if atr / price > AMR_ATR_MAX_PCT:
                    size_multiplier = 0.6

                # Size reduction for very quiet market (atr_zscore < -1)
                # Данные: тихий рынок → маленький PnL, высокий риск шумовых стопов
                _sz_atr_zscore = float((d.get("atr_zscore") or 0.0) if d else 0.0)
                if _sz_atr_zscore < -1.0:
                    size_multiplier = min(size_multiplier, 0.5)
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
                trade_usd = max(AMR_SIZE_USD_BASE, _risk_sized_margin or 0.0) * size_multiplier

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
                _amr_exit_levels[symbol] = exit_levels
                _amr_last_entry_time[symbol] = time.time()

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
                        async with _amr_open_trade_lock:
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
                                _amr_exit_levels.pop(symbol, None)
                                _amr_entry_price.pop(symbol, None)
                                _amr_entry_atr.pop(symbol, None)
                                _amr_entry_side.pop(symbol, None)
                                _amr_trailing_sl.pop(symbol, None)
                                _amr_trailing_activated.pop(symbol, None)
                                _amr_prev_positions.discard(symbol)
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
                            if symbol in _amr_exit_levels:
                                _el = _amr_exit_levels[symbol]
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
                            logger.info(
                                "✅ [AMR] Trade opened: %s %s @ %.4f (signal=%.4f) margin=$%.2fx%d notional=$%.2f amount=%.6f",
                                symbol,
                                side,
                                _fill_price,
                                price,
                                _actual_margin_usd,
                                _actual_leverage,
                                _actual_notional,
                                _actual_amount,
                            )
                            _amr_lifecycle(
                                "OPENED",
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
                            _amr_entry_price[symbol] = _fill_price
                            _amr_entry_atr[symbol]   = float(atr)
                            _amr_entry_side[symbol]  = side
                            _amr_trailing_sl.pop(symbol, None)
                            _amr_trailing_activated.pop(symbol, None)
                            _opened = True
                            break
                    except Exception as e:
                        _last_open_error = e
                        logger.error(f"❌ [AMR] Failed to open trade {symbol}: {e}")
                    if _retry == 0:
                        await asyncio.sleep(1.0)
                if not _opened:
                    logger.warning(f"[AMR] open_trade final failure {symbol}: {_last_open_error}")
                    _amr_exit_levels.pop(symbol, None)
                    if not _keep_failure_cooldown:
                        _amr_last_entry_time.pop(symbol, None)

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
