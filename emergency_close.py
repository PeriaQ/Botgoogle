import ccxt.async_support as ccxt
import os
import asyncio
from dotenv import load_dotenv

async def main():
    load_dotenv()
    exchange = ccxt.binance({
        "apiKey": os.environ.get("API_KEY"),
        "secret": os.environ.get("API_SECRET"),
        "enableRateLimit": True,
        "options": {"defaultType": "future"}
    })
    
    try:
        positions = await exchange.fapiPrivateV2GetPositionRisk()
        closed_count = 0
        for pos in positions:
            amt = float(pos["positionAmt"])
            if amt != 0:
                sym = pos["symbol"]
                print(f"Closing open position: {sym} amount {amt}")
                side = "sell" if amt > 0 else "buy"
                try:
                    order = await exchange.create_market_order(sym, side, abs(amt))
                    print("Successfully closed, order ID:", order.get("id"))
                    closed_count += 1
                except Exception as e:
                    print(f"Failed to close {sym}: {e}")
        
        if closed_count == 0:
            print("No open positions found to close.")
    except Exception as e:
        print("Error fetching positions:", e)
    finally:
        await exchange.close()

if __name__ == "__main__":
    asyncio.run(main())
