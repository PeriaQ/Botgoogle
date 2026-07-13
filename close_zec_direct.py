#!/usr/bin/env python3
"""
Direct close of ZEC position using Binance API
"""
import asyncio
import os
import sys
import json
from pathlib import Path

# Load .env first
try:
    from dotenv import load_dotenv
    load_dotenv(override=True)
except:
    pass

# Get API credentials from env or bot_settings
settings_file = Path(__file__).parent / "bot_settings.json"
api_key = os.getenv("API_KEY", "").strip()
api_secret = os.getenv("API_SECRET", "").strip()

if not api_key or not api_secret:
    if settings_file.exists():
        with open(settings_file) as f:
            settings = json.load(f)
            api_key = settings.get("API_KEY", "").strip()
            api_secret = settings.get("API_SECRET", "").strip()

if not api_key or not api_secret:
    print("[ERROR] No API credentials found in bot_settings.json or environment")
    sys.exit(1)

try:
    import ccxt.pro as ccxt
except ImportError:
    import ccxt
    ccxt = type('ccxt', (), {'binance': lambda **kw: __import__('ccxt').binance(**kw)})()

async def close_zec_position():
    """Close ZEC/USDT:USDT position on Binance"""
    try:
        exchange = ccxt.binance({
            'apiKey': api_key,
            'secret': api_secret,
            'enableRateLimit': True,
            'options': {
                'defaultType': 'future',
                'sandbox': False,
            }
        })
        
        symbol = "ZEC/USDT:USDT"
        
        # Get current position
        print(f"[*] Fetching {symbol} position...")
        positions = await exchange.fetch_positions()
        
        zec_pos = None
        for p in positions:
            if p.get('symbol') == symbol:
                zec_pos = p
                break
        
        if not zec_pos or (zec_pos.get('contractSize') or 0) == 0:
            print(f"[!] No active position found for {symbol}")
            await exchange.close()
            return
        
        print(f"[✓] Found position:")
        print(f"    Side: {zec_pos.get('side')}")
        print(f"    Size: {zec_pos.get('contractSize')} contracts")
        print(f"    Entry: {zec_pos.get('percentage')}%")
        
        # Close position
        side = zec_pos.get('side')
        contracts = abs(float(zec_pos.get('contractSize') or 0))
        
        if contracts > 0:
            # Opposite side to close
            close_side = 'sell' if side == 'long' else 'buy'
            
            print(f"\n[*] Closing with market order: {close_side} {contracts} {symbol}")
            
            order = await exchange.create_market_order(
                symbol=symbol,
                side=close_side,
                amount=contracts,
                params={'reduceOnly': True}
            )
            
            print(f"[✓] Order placed successfully!")
            print(f"    Order ID: {order.get('id')}")
            print(f"    Status: {order.get('status')}")
        
        await exchange.close()
        
    except Exception as e:
        print(f"[ERROR] {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    asyncio.run(close_zec_position())
