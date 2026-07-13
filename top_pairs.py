import urllib.request, json

def get_top_volume():
    url = "https://fapi.binance.com/fapi/v1/ticker/24hr"
    req = urllib.request.Request(url)
    with urllib.request.urlopen(req) as response:
        data = json.loads(response.read())
        
    # Sort by quoteVolume descending
    sorted_data = sorted(data, key=lambda x: float(x.get("quoteVolume", 0)), reverse=True)
    
    current_pairs = {"ETHUSDT", "BNBUSDT", "LINKUSDT", "AVAXUSDT", "INJUSDT", "NEARUSDT", "SUIUSDT", "XRPUSDT", "SOLUSDT", "AAVEUSDT", "DYDXUSDT", "DOTUSDT", "BTCUSDT"}
    
    print(f"{'Symbol':<15} | {'Volume (M USDT)':<15} | {'Status'}")
    print("-" * 50)
    
    count = 0
    for item in sorted_data:
        symbol = item["symbol"]
        if not symbol.endswith("USDT"): continue
        if "_" in symbol: continue # skip delivery contracts
        
        vol_m = float(item["quoteVolume"]) / 1_000_000
        
        if symbol in current_pairs:
            status = "Already used"
        else:
            status = "NEW"
            count += 1
            
        print(f"{symbol:<15} | {vol_m:,.0f}M | {status}")
        
        if count >= 10: # find 10 new pairs
            break

if __name__ == "__main__":
    get_top_volume()
