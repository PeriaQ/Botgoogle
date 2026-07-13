import urllib.request
import json

url = "https://fapi.binance.com/fapi/v1/klines?symbol=BSBUSDT&interval=5m&limit=20"
try:
    req = urllib.request.urlopen(url)
    data = json.loads(req.read())
    
    highs = [float(k[2]) for k in data]
    lows = [float(k[3]) for k in data]
    closes = [float(k[4]) for k in data]
    
    def calc_atr(highs, lows, closes, period=14):
        tr = []
        for i in range(1, len(closes)):
            h = highs[i]
            l = lows[i]
            pc = closes[i-1]
            tr.append(max(h - l, abs(h - pc), abs(l - pc)))
        # simple moving average of TR for the last period
        return sum(tr[-period:]) / period

    atr = calc_atr(highs, lows, closes)
    print(f"BSB ATR 14: {atr}")
    
    # Check trail activation threshold
    atr_threshold = atr * 0.5
    print(f"Trail Activation threshold (0.5 * ATR): {atr_threshold}")
    
    entry = 0.58672
    current = closes[-1]
    profit = current - entry
    print(f"Current Profit: {profit}")
    print(f"Should activate: {profit >= atr_threshold}")
except Exception as e:
    print(e)
