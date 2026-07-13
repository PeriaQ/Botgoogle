import sys
sys.path.insert(0, '/home/ubuntu/bot')
import asyncio, aiohttp, time
import market_scanner as ms

async def check():
    connector = aiohttp.TCPConnector(ssl=True)
    session = aiohttp.ClientSession(connector=connector)
    
    # Пары из последних сделок
    pairs = ["SPXUSDT", "WETUSDT", "ARIAUSDT", "UBUSDT", "PLAYUSDT"]
    
    print(f"{'Пара':<14} {'Спред%':>8} {'DEX цена':>12} {'Liq $K':>10} {'DEX':>10}")
    for sym in pairs:
        base = sym.replace("USDT", "")
        # Получаем цену с Binance
        async with session.get(
            f"https://fapi.binance.com/fapi/v1/ticker/price?symbol={sym}",
            timeout=aiohttp.ClientTimeout(total=3)
        ) as r:
            fut = float((await r.json()).get("price", 0))
        
        # Получаем DEX цену через Jupiter
        await asyncio.sleep(0.3)
        try:
            async with session.get(
                "https://api.jup.ag/price/v2",
                params={"ids": ",".join(ms.SOLANA_MINT_CACHE.get(base, [base]))},
                timeout=aiohttp.ClientTimeout(total=5)
            ) as r:
                if r.status == 200:
                    jdata = await r.json()
        except Exception:
            pass
        
        # Через DexScreener
        async with session.get(
            f"https://api.dexscreener.com/latest/dex/search?q={base}",
            timeout=aiohttp.ClientTimeout(total=5)
        ) as r:
            ddata = await r.json()
        
        pairs_dex = [p for p in (ddata.get("pairs") or [])
                     if p.get("chainId") in ["solana","bsc","base","arbitrum"]
                     and p.get("baseToken",{}).get("symbol","").upper() == base.upper()
                     and float(p.get("liquidity",{}).get("usd",0) or 0) > 50000]
        
        if pairs_dex:
            best = max(pairs_dex, key=lambda p: float(p.get("liquidity",{}).get("usd",0) or 0))
            dex_price = float(best.get("priceUsd") or 0)
            liq = float(best.get("liquidity",{}).get("usd",0) or 0)
            chain = best.get("chainId","?")
            spread = (fut - dex_price) / dex_price * 100 if dex_price > 0 else 0
            print(f"{sym:<14} {spread:>8.2f}% {dex_price:>12.6f} {liq/1000:>9.0f}K {chain:>10}")
        else:
            print(f"{sym:<14} {'нет DEX':>8}")
        
        await asyncio.sleep(0.5)
    
    await session.close()

asyncio.run(check())
