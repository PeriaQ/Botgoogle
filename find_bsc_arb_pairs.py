# find_bsc_arb_pairs.py
# Запуск: python find_bsc_arb_pairs.py
import asyncio, aiohttp, json

CHAINS = ["bsc", "arbitrum"]
MIN_LIQ = 200_000   # $200K минимум

async def main():
    # Берём все фьючерсы с Binance
    async with aiohttp.ClientSession() as s:
        r = await s.get("https://fapi.binance.com/fapi/v1/ticker/24hr")
        tickers = await r.json()
    
    symbols = [
        t["symbol"].replace("USDT","")
        for t in tickers
        if t["symbol"].endswith("USDT")
        and 1_000_000 <= float(t["quoteVolume"]) <= 100_000_000
    ]
    print(f"Фьючерсов в диапазоне: {len(symbols)}")

    results = []
    async with aiohttp.ClientSession() as s:
        for i, sym in enumerate(symbols):
            try:
                async with s.get(
                    f"https://api.dexscreener.com/latest/dex/search?q={sym}",
                    timeout=aiohttp.ClientTimeout(total=5)
                ) as r:
                    if r.status != 200:
                        # Если DexScreener лимитирует, подождем дольше
                        if r.status == 429:
                            print(f"Rate limited (429) on {sym}, sleeping 2s...")
                            await asyncio.sleep(2.0)
                        else:
                            print(f"Skipping {sym}: HTTP {r.status}")
                        continue
                        
                    try:
                        data = await r.json()
                    except Exception:
                        text = await r.text()
                        print(f"Failed to parse JSON for {sym}: {text[:100]}")
                        continue

                    if not isinstance(data, dict):
                        print(f"Skipping {sym}: invalid JSON format (got type {type(data)})")
                        continue

                    for p in (data.get("pairs") or []):
                        if p.get("chainId") not in CHAINS: continue
                        if p.get("baseToken",{}).get("symbol","").upper() != sym: continue
                        liq = float(p.get("liquidity",{}).get("usd",0) or 0)
                        vol = float(p.get("volume",{}).get("h24",0) or 0)
                        if liq < MIN_LIQ: continue
                        results.append({
                            "symbol": sym+"USDT",
                            "chain": p["chainId"],
                            "dex": p.get("dexId"),
                            "pool": p.get("pairAddress"),
                            "liq": liq,
                            "vol24": vol,
                            "price": float(p.get("priceUsd") or 0),
                        })
            except Exception as e:
                print(f"Error fetching {sym}: {e}")
            
            # Небольшая пауза для избежания 429-ошибок
            await asyncio.sleep(0.3)

    results.sort(key=lambda x: x["liq"], reverse=True)
    print("\n=== TOP BSC/ARBITRUM ARB PAIRS ===")
    print(json.dumps(results[:30], indent=2))

asyncio.run(main())
