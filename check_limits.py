import urllib.request, json
resp = urllib.request.urlopen("https://fapi.binance.com/fapi/v1/exchangeInfo")
data = json.loads(resp.read())
for s in data["symbols"]:
    if s["symbol"] in ["BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT"]:
        filters = {f["filterType"]: f for f in s["filters"]}
        min_qty = float(filters["LOT_SIZE"]["minQty"])
        min_notional = float(filters.get("MIN_NOTIONAL", {}).get("notional", 5.0))
        print(f"{s['symbol']}: minQty={min_qty}, minNotional={min_notional}")
