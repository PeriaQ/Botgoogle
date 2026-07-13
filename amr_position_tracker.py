import logging
import os
import time
import numpy as np
from typing import Any

from amr_context import AmrBotContext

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
                
                live_pos = await self.engine.base.fetch_live_position(symbol)
                if not live_pos:
                    if not self.engine.has_position(symbol):
                        self.ctx.exit_levels.pop(symbol, None)
                        self.ctx.entry_price.pop(symbol, None)
                        self.ctx.entry_atr.pop(symbol, None)
                        self.ctx.entry_side.pop(symbol, None)
                        self.ctx.trailing_sl.pop(symbol, None)
                        self.ctx.trailing_activated.pop(symbol, None)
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
                        self.ctx.entry_price.pop(symbol, None)
                        self.ctx.entry_atr.pop(symbol, None)
                        self.ctx.entry_side.pop(symbol, None)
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
                    safe_regime = _d.get("regime", "UNKNOWN")
                    trail_ctx = _amr_trailing_context(symbol, side, _d, current_price, profit_atr, regime=safe_regime)
                    
                    if profit_move >= atr * self.trailing_activation_r:
                        self.ctx.trailing_activated[symbol] = True
                        
                    if self.ctx.trailing_activated.get(symbol):
                        trail_mult = float(trail_ctx.get("trail_mult") or self.trailing_atr_mult)
                        be_buffer = atr * self.breakeven_buffer_atr
                        
                        if side == "LONG":
                            new_sl = current_price - atr * trail_mult
                            new_sl = max(new_sl, entry + be_buffer) # Breakeven enforcement
                            self.ctx.trailing_sl[symbol] = max(self.ctx.trailing_sl[symbol], new_sl)
                            trail_updated = float(pos.get("trail_sl") or 0.0) < self.ctx.trailing_sl[symbol]
                        else:
                            new_sl = current_price + atr * trail_mult
                            new_sl = min(new_sl, entry - be_buffer) # Breakeven enforcement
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
                logger.debug(f"[AMR Tracker] monitor position error {symbol}: {e}")
