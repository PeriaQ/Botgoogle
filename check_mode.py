import asyncio
import os
import sys
from dotenv import load_dotenv
import ccxt.async_support as ccxt

async def main():
    load_dotenv('/home/ubuntu/bot/.env')
    api_key = os.getenv('BINANCE_API_KEY') or os.getenv('API_KEY')
    secret = os.getenv('BINANCE_API_SECRET') or os.getenv('SECRET_KEY') or os.getenv('API_SECRET')
    
    print(f"Key loaded: {bool(api_key)}")
    ex = ccxt.binanceusdm({
        'apiKey': api_key,
        'secret': secret,
        'enableRateLimit': True
    })
    try:
        mode = await ex.fetch_position_mode()
        print('POSITION MODE:', mode)
        balance = await ex.fetch_balance()
        print('USDT BALANCE:', balance.get('USDT', {}))
    except Exception as e:
        print('Error:', e)
    await ex.close()

if __name__ == '__main__':
    asyncio.run(main())
