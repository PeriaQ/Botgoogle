#!/usr/bin/env python3
"""
Check current bot configuration values
"""
import os
import sys
from pathlib import Path

# Load .env
try:
    from dotenv import load_dotenv
    load_dotenv(override=True)
except:
    pass

sys.path.insert(0, str(Path(__file__).parent))

# Import bot module to see loaded values
try:
    from trading_bot_v8_3 import (
        TRADE_USD_BASE, TRADE_USD_MIN, TRADE_USD_MAX,
        LEVERAGE, BTC_LEVERAGE,
        LONG_SIZE_MULT, SHORT_SIZE_MULT,
        WHITELIST_SIZE_BOOST,
        SYMBOL_WHITELIST
    )
    
    print("\n" + "="*70)
    print("🤖 CURRENT BOT CONFIGURATION")
    print("="*70)
    
    print("\n📊 POSITION SIZING:")
    print(f"  TRADE_USD_BASE: {TRADE_USD_BASE}")
    print(f"  TRADE_USD_MIN: {TRADE_USD_MIN}")
    print(f"  TRADE_USD_MAX: {TRADE_USD_MAX}")
    print(f"  LEVERAGE: {LEVERAGE}")
    print(f"  BTC_LEVERAGE: {BTC_LEVERAGE}")
    
    print("\n🔄 MULTIPLIERS:")
    print(f"  LONG_SIZE_MULT: {LONG_SIZE_MULT}")
    print(f"  SHORT_SIZE_MULT: {SHORT_SIZE_MULT}")
    print(f"  WHITELIST_SIZE_BOOST: {WHITELIST_SIZE_BOOST}")
    
    print("\n✅ WHITELIST SYMBOLS:")
    for sym in sorted(SYMBOL_WHITELIST):
        print(f"  - {sym}")
    
    print("\n" + "="*70)
    print("📈 EXPECTED POSITION SIZES:")
    print("="*70)
    
    # Calculate expected sizes
    zec_is_whitelisted = "ZEC" in SYMBOL_WHITELIST
    
    print(f"\nZEC ('ZEC/USDT:USDT' in SYMBOL_WHITELIST): {zec_is_whitelisted}")
    
    base_usd = TRADE_USD_BASE
    if zec_is_whitelisted:
        boosted_usd = base_usd * (1.0 + WHITELIST_SIZE_BOOST)
    else:
        boosted_usd = base_usd
    
    notional_long = boosted_usd * LONG_SIZE_MULT * LEVERAGE
    
    print(f"  Base USD: {base_usd}")
    print(f"  After whitelist boost (+{WHITELIST_SIZE_BOOST*100:.0f}%): {boosted_usd:.2f}")
    print(f"  After LONG mult (×{LONG_SIZE_MULT}): {boosted_usd * LONG_SIZE_MULT:.2f}")
    print(f"  NOTIONAL (× {LEVERAGE} leverage): {notional_long:.2f} USD")
    print(f"  ⚠️  ACTUAL NOTIONAL OBSERVED: 250.0 USD")
    print(f"  ⚠️  DIFFERENCE: {250.0 / notional_long:.1f}x too large!")
    
    print("\n" + "="*70 + "\n")
    
except Exception as e:
    print(f"[ERROR] Failed to import bot module: {e}")
    import traceback
    traceback.print_exc()
    sys.exit(1)
