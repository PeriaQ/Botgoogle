import re
import os
import shutil

fname = '/home/vpiro/bot/trading_bot_v9_amr.py'
bak = '/home/vpiro/bot/trading_bot_v9_amr.py.bak_predi'

# Restore from backup
shutil.copy(bak, fname)

with open(fname, 'r', encoding='utf-8') as f:
    lines = f.readlines()

# 1. Substitute variables in all lines
replacements = {
    r'\b_amr_position_manager\b': '_ctx.position_manager',
    r'\b_amr_risk_manager\b': '_ctx.risk_manager',
    r'\b_amr_exit_levels\b': '_ctx.exit_levels',
    r'\b_amr_last_entry_time\b': '_ctx.last_entry_time',
    r'\b_amr_process_start_time\b': '_ctx.process_start_time',
    r'\b_amr_regime_detectors\b': '_ctx.regime_detectors',
    r'\b_amr_daily_reset_time\b': '_ctx.daily_reset_time',
    r'\b_amr_scan_counter\b': '_ctx.scan_counter',
    r'\b_amr_signal_cache\b': '_ctx.signal_cache',
    r'\b_amr_ws_restart_event\b': '_ctx.ws_restart_event',
    r'\b_amr_scoring_eng\b': '_ctx.scoring_eng',
    r'\b_amr_trailing_sl\b': '_ctx.trailing_sl',
    r'\b_amr_trailing_activated\b': '_ctx.trailing_activated',
    r'\b_amr_trailing_gear_log_state\b': '_ctx.trailing_gear_log_state',
    r'\b_amr_entry_price\b': '_ctx.entry_price',
    r'\b_amr_entry_atr\b': '_ctx.entry_atr',
    r'\b_amr_entry_side\b': '_ctx.entry_side',
    r'\b_amr_prev_positions\b': '_ctx.prev_positions',
    r'\b_amr_scan_locks\b': '_ctx.scan_locks',
    r'\b_amr_scanning\b': '_ctx.scanning',
    r'\b_amr_open_trade_lock\b': '_ctx.open_trade_lock',
    r'\b_amr_block_log_summary\b': '_ctx.block_log_summary',
    r'\b_amr_block_log_last_flush\b': '_ctx.block_log_last_flush',
    r'\b_amr_runtime_unsupported_symbols\b': '_ctx.runtime_unsupported_symbols',
    r'\b_amr_toxic_symbol_cache\b': '_ctx.toxic_symbol_cache',
    r'\b_amr_toxic_symbol_cache_ts\b': '_ctx.toxic_symbol_cache_ts',
    r'\b_amr_open_position_rest_refresh_ts\b': '_ctx.open_position_rest_refresh_ts',
    r'\b_amr_persistent_cooldowns\b': '_ctx.persistent_cooldowns',
    r'\b_amr_audit_mismatch_counts\b': '_ctx.audit_mismatch_counts',
    r'\b_amr_consecutive_symbol_losses\b': '_ctx.consecutive_symbol_losses',
    r'\b_amr_audit_reconcile_ts\b': '_ctx.audit_reconcile_ts',
    r'\b_amr_scan_reject_summary\b': '_ctx.scan_reject_summary',
}

for i in range(len(lines)):
    for old, new in replacements.items():
        lines[i] = re.sub(old, new, lines[i])

# 2. Fix syntax errors for "global _ctx.xxx"
for i in range(len(lines)):
    lines[i] = re.sub(r'global\s+_ctx\.[a_zA-Z0-9_]+(,\s*_ctx\.[a_zA-Z0-9_]+)*', '', lines[i])
    lines[i] = re.sub(r'global\s+_shutdown_requested,\s*_ctx\.ws_restart_event', 'global _shutdown_requested', lines[i])

code = "".join(lines)

# 3. Carefully remove ONLY _amr_monitor_positions
# It starts at `async def _amr_monitor_positions():` and ends when the next top-level def/async def appears.
start_idx = -1
end_idx = -1
lines = code.split('\n')
for i, line in enumerate(lines):
    if line.startswith('async def _amr_monitor_positions()'):
        start_idx = i
    elif start_idx != -1 and i > start_idx + 1 and (line.startswith('def ') or line.startswith('async def ')):
        end_idx = i
        break

if start_idx != -1 and end_idx != -1:
    lines = lines[:start_idx] + lines[end_idx:]
code = '\n'.join(lines)

# 4. Remove original variable initializations (around lines 400-450) safely
code = re.sub(r'_ctx\.position_manager = PositionManager\(\).*?_ctx\.scan_reject_summary: Dict\[str, int\] = \{\}', '', code, flags=re.DOTALL)

# 5. Insert DI block carefully after _engine = EngineContext(_base)
insert_block = """
# AMR V10 ARCHITECTURE INJECTION
from amr_context import AmrBotContext
from amr_scanner import AmrScanner
from amr_position_tracker import AmrPositionTracker

_ctx = AmrBotContext()
_scanner = AmrScanner(_ctx, _engine)
_tracker = AmrPositionTracker(_ctx, _engine)
# END AMR V10
"""
e_pos = code.find('_engine = EngineContext(_base)')
if e_pos != -1:
    i_pos = code.find('\n', e_pos) + 1
    code = code[:i_pos] + '\n' + insert_block + '\n' + code[i_pos:]

# 6. Override the strategy methods
strategy_block = """class AmrStrategy:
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
"""

# Replace the old strategy instantiation block
# The old block looks like:
# class AmrStrategy:
# ...
# _amr_strategy: Strategy = cast(Strategy, AmrStrategy())
# ...
# _install_strategy_adapter(_amr_strategy)

code = re.sub(r'class AmrStrategy:.*_install_strategy_adapter\(_amr_strategy\)', strategy_block, code, flags=re.DOTALL)

with open(fname, 'w', encoding='utf-8') as f:
    f.write(code)

print("Safe Dependency Injection complete!")
