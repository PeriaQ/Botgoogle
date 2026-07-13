import re

with open('/home/vpiro/bot/amr_context.py', 'r', encoding='utf-8') as f:
    ctx_code = f.read()

with open('/home/vpiro/bot/amr_scanner.py', 'r', encoding='utf-8') as f:
    scanner_code = f.read()

with open('/home/vpiro/bot/amr_position_tracker.py', 'r', encoding='utf-8') as f:
    tracker_code = f.read()

def strip_imports(code):
    return re.sub(r'^(import|from) .*?$', '', code, flags=re.MULTILINE)

ctx_code = strip_imports(ctx_code).strip()
scanner_code = strip_imports(scanner_code).strip()
tracker_code = strip_imports(tracker_code).strip()

with open('/home/vpiro/bot/trading_bot_v9_amr.py', 'r', encoding='utf-8') as f:
    main_code = f.read()

injection = f"\n\n# --- INLINED CLASSES ---\n{ctx_code}\n\n{scanner_code}\n\n{tracker_code}\n\n# --- END INLINED CLASSES ---\n"

main_code = re.sub(r'from amr_context import AmrBotContext\nfrom amr_scanner import AmrScanner\nfrom amr_position_tracker import AmrPositionTracker', injection, main_code)

main_code = re.sub(r'(AMR_SIZE_USD_BASE\s*=\s*)[\d\.]+', r'\g<1>5.0', main_code)
main_code = re.sub(r'(AMR_LEVERAGE\s*=\s*)[\d\.]+', r'\g<1>9', main_code)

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

for old, new in replacements.items():
    main_code = re.sub(old, new, main_code)

with open('/home/vpiro/bot/trading_bot_v9_amr.py', 'w', encoding='utf-8') as f:
    f.write(main_code)

print("Inlined successfully!")
