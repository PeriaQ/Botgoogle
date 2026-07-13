import asyncio
from trading_bot_v8_3 import exchange

async def main():
    await exchange.cancel_all_orders("BNB/USDT:USDT")
    print("Canceled BNB orders")

asyncio.run(main())
