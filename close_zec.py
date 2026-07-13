#!/usr/bin/env python3
"""
Скрипт для закрытия позиции ZEC/USDT:USDT
"""
import asyncio
import sys
import json
from pathlib import Path

# Import trading bot base module
sys.path.insert(0, str(Path(__file__).parent))

async def close_zec():
    """Close ZEC position"""
    try:
        # Try to import from trading_bot_v8_3
        from trading_bot_v8_3 import close_position
        
        symbol = "ZEC/USDT:USDT"
        reason = "manual_close_for_testing"
        
        print(f"[*] Closing position {symbol}...")
        result = await close_position(symbol, reason=reason)
        
        if result and result.get("success"):
            print(f"[✓] Position closed successfully!")
            print(f"    PnL: {result.get('pnl', 'N/A')} USDT")
            print(f"    Reason: {reason}")
        else:
            print(f"[!] Failed to close position: {result}")
            
    except Exception as e:
        print(f"[ERROR] {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    asyncio.run(close_zec())
