import asyncio
import ccxt.async_support as ccxt
import os

async def main():
    try:
        from dotenv import load_dotenv
        load_dotenv("/home/ubuntu/bot/.env")
        api_key = os.getenv("API_KEY")
        secret = os.getenv("API_SECRET")
        
        exchange = ccxt.binanceusdm({
            'apiKey': api_key,
            'secret': secret,
            'enableRateLimit': True,
        })
        
        raw = await exchange.fetch_positions(['SOL/USDT:USDT'])
        print("fetch_positions output:")
        print(raw)
        
        await exchange.close()
    except Exception as e:
        print("Error:", e)

if __name__ == "__main__":
    asyncio.run(main())
