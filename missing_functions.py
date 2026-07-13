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
            side = str(pos.get("side") or _amr_entry_side.get(symbol) or "").upper()
            entry = float(pos.get("entry_price") or _amr_entry_price.get(symbol) or current_price)
            amount = float(pos.get("amount") or 0.0)
            atr = float(_amr_entry_atr.get(symbol) or 0.0)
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
                _amr_trailing_sl.pop(symbol, None)
                _amr_trailing_activated.pop(symbol, None)
                _amr_entry_price.pop(symbol, None)
                _amr_entry_atr.pop(symbol, None)
                _amr_entry_side.pop(symbol, None)
                continue

            early_aborted = await _amr_maybe_early_abort_failed_entry(
                symbol,
                pos,
                side=side,
                pnl_usd=pnl_usd,
                atr=atr,
            )
            if early_aborted:
                _amr_trailing_sl.pop(symbol, None)
                _amr_trailing_activated.pop(symbol, None)
                _amr_entry_price.pop(symbol, None)
                _amr_entry_atr.pop(symbol, None)
                _amr_entry_side.pop(symbol, None)
                continue

            partial_done = await _amr_maybe_partial_profit_take(
                symbol,
                pos,
                side=side,
                current_price=current_price,
                pnl_usd=pnl_usd,
                atr=atr,
            )
            if partial_done:
                continue

            if AMR_FULL_PROFIT_TAKE_ENABLED and AMR_FULL_PROFIT_TAKE_USD > 0 and pnl_usd >= AMR_FULL_PROFIT_TAKE_USD:
                await _engine.close_trade(symbol, reason="amr_profit_take_close")
                _amr_trailing_sl.pop(symbol, None)
                _amr_trailing_activated.pop(symbol, None)
                _amr_entry_price.pop(symbol, None)
                _amr_entry_atr.pop(symbol, None)
                _amr_entry_side.pop(symbol, None)
                _amr_lifecycle(
                    "CLOSED",
                    symbol,
                    side,
                    reason="amr_profit_take_close",
                    pnl=pnl_usd,
                    target=AMR_FULL_PROFIT_TAKE_USD,
                )
                continue

            if (AMR_DYNAMIC_SL_ENABLED or AMR_USE_TRAILING_STOP) and symbol not in _amr_trailing_sl:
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
                _amr_trailing_sl[symbol] = entry - atr * _sl_mult if side == "LONG" else entry + atr * _sl_mult
                _amr_trailing_activated[symbol] = False
                logger.debug(f"[AMR DYNAMIC SL] {symbol} {side} atr_zscore={_atr_zscore:.2f} sl_mult={_sl_mult:.1f} sl={_amr_trailing_sl[symbol]:.4f}")

            if AMR_USE_TRAILING_STOP and symbol in _amr_trailing_sl:
                profit_move = current_price - entry if side == "LONG" else entry - current_price
                profit_atr = profit_move / atr if atr > 0 else 0.0
                trail_ctx = _amr_trailing_context(symbol, side, _d, current_price, profit_atr)
                if profit_move >= atr * AMR_TRAILING_ACTIVATION_R:
                    _amr_trailing_activated[symbol] = True
                if _amr_trailing_activated.get(symbol):
                    trail_mult = float(trail_ctx.get("trail_mult") or AMR_TRAILING_ATR_MULT)
                    if side == "LONG":
                        _amr_trailing_sl[symbol] = max(_amr_trailing_sl[symbol], current_price - atr * trail_mult)
                        trail_updated = float(pos.get("trail_sl") or 0.0) < _amr_trailing_sl[symbol]
                    else:
                        _amr_trailing_sl[symbol] = min(_amr_trailing_sl[symbol], current_price + atr * trail_mult)
                        current_trail = float(pos.get("trail_sl") or 0.0)
                        trail_updated = current_trail == 0.0 or current_trail > _amr_trailing_sl[symbol]
                    if trail_updated:
                        pos["trail_sl"] = _amr_trailing_sl[symbol]
                        pos["sl"] = _amr_trailing_sl[symbol]
                        _engine.set_position(symbol, pos)
                        _engine.save_positions()
                        _engine.update_exchange_sl_order(symbol, side, amount, _amr_trailing_sl[symbol])
                        _amr_log_trailing_gear(symbol, side, trail_ctx, current_price, entry, atr, profit_atr)
                        logger.info(
                            "[AMR TRAIL] %s %s mark=%.6g entry=%.6g atr=%.6g sl=%.6g mult=%.2f z=%.2f gear=%s",
                            symbol,
                            side,
                            current_price,
                            entry,
                            atr,
                            _amr_trailing_sl[symbol],
                            trail_mult,
                            float(trail_ctx.get("atr_zscore") or 0.0),
                            trail_ctx.get("gear"),
                        )
        except Exception as e:
            logger.debug(f"[AMR] monitor position error {symbol}: {e}")


async def scan_signals_amr(target_symbol: str = None):  # noqa: F811
    """
    v3.3-final signal scanner: regime detection + entry validation + scoring.
    target_symbol: if set, scan only that one symbol (WS candle-close path).
                   if None, scan all engine symbols (periodic polling path).
    """
    global _amr_scan_counter
    global _amr_scan_reject_summary
    global _amr_news_pause_active, _amr_news_pause_reason, _amr_news_pause_since
    _amr_scan_counter += 1

    _daily_stats_reset()
    _sync_amr_daily_pnl_from_base()
    await _amr_monitor_positions()

    startup_age = time.time() - _amr_process_start_time
    if startup_age < AMR_STARTUP_NO_TRADE_SEC:
        if _amr_scan_counter % 12 == 0:
            logger.info(
                "[AMR] Startup entry warmup %.0fs/%.0fs — monitoring only",
                startup_age,
                AMR_STARTUP_NO_TRADE_SEC,
            )
        return

    # --- MACRO NEWS FILTER ---
    news_allowed, news_reason = news_filter.is_trading_allowed()
    if not news_allowed:
        if not _amr_news_pause_active or str(news_reason) != _amr_news_pause_reason:
            _amr_news_pause_since = time.time()
            logger.info("🛑 [NEWS PAUSE START] Trading paused due to High Impact News: %s", news_reason)
        _amr_news_pause_active = True
        _amr_news_pause_reason = str(news_reason)
        if _amr_scan_counter % 12 == 0:  # log every 1 minute assuming 5s scan
            logger.info(
                "🛑 [NEWS PAUSE ACTIVE] reason=%s paused_for=%.0fs scan=%d pos=%s",
                _amr_news_pause_reason,
                time.time() - _amr_news_pause_since,
                _amr_scan_counter,
                _engine.position_symbols() or "none",
            )
        return
    if _amr_news_pause_active:
        logger.info(
            "✅ [NEWS PAUSE END] Trading resumed after %.0fs reason=%s",
            time.time() - _amr_news_pause_since,
            _amr_news_pause_reason or "unknown",
        )
    _amr_news_pause_active = False
    _amr_news_pause_reason = ""
    _amr_news_pause_since = 0.0
    # -------------------------

    if _amr_scan_counter % 60 == 0:
        logger.info(
            "[AMR] Scan #%s | Mode: TREND=%s ENTRY=5M | Symbols: %s",
            _amr_scan_counter,
            "15m" if AMR_REGIME_MODE_15M else "5m",
            len(_engine.symbols)
        )

    # Каждые 30 сканов (~5 мин) — детальный режим по всем символам
    if _amr_scan_counter % 30 == 0:
        lines = []
        for _sym in _engine.symbols:
            _c15 = _get_candles_15m(_sym)
            if len(_c15) >= 50:
                _det = _get_detector(_sym, "15m")
                _r = _det.detect(_c15)
                lines.append(f"{_sym.split('/')[0]}={_r.regime}(adx={_r.adx:.0f})")
        if lines:
            logger.info("[AMR REGIME] %s", "  ".join(lines))
        open_pos = _engine.position_symbols()
        daily_pnl = _engine.daily_pnl
        logger.info(
            "[AMR STATUS] scan=%d positions=%s daily_pnl=%s",
            _amr_scan_counter,
            open_pos if open_pos else "none",
            f"{daily_pnl:.4f}" if daily_pnl is not None else "n/a",
        )
    
    # DEBUG: Log regime data every 300 scans with all symbols loaded
    if _amr_scan_counter % 300 == 0 and len(_engine.symbols) > 3:  # Every 5 minutes after warmup
        for sym in _engine.symbols[:5]:  # Check first 5 symbols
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
        _amr_scan_reject_summary = {}
    
    # DEBUG: Log number of symbols at start
    if _amr_scan_counter == 1:
        logger.info(f"[DEBUG] SYMBOLS={_engine.symbols[:3]} len={len(_engine.symbols)}")

    _symbols_to_scan = [target_symbol] if target_symbol else _engine.symbols
    for symbol in _symbols_to_scan:
        # ⚠️ CRITICAL: Prevent parallel scanning of same symbol
        # If this symbol is already being scanned (from WS callback or main loop),
        # skip to prevent log duplication and inconsistent state
